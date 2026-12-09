%% @doc One WebRTC signaling connection (S10-B: rooms and signaling kernel).
%%
%% State machine, all in one process per connection:
%%
%%   handshake -> authenticating -> active
%%
%%   * `handshake' -- collect the RFC 6455 upgrade request head within one total
%%     `handshake_read_timeout_ms' window, take the room from the path
%%     (`/websocket/<room>', R-T1), then call `ws_handshake:accept/2'. A client
%%     that offers no common subprotocol is
%%     refused with HTTP 400, never silently upgraded (R-T6); so is a path that
%%     names no room.
%%   * `authenticating' -- the auth window (`auth_timeout_ms', default 5000)
%%     is armed. The only accepted frame is a text frame
%%     `{"event":"authenticate","data":{...}}'; anything else gets an
%%     `unauthorized' reply and the connection stays open for another try.
%%     Timeout -> close 1008.
%%   * `active' -- the connection is in its room. A text frame carrying `to' is
%%     relayed to that peer (`webrtc_dispatch'); a frame without `to' gets
%%     `invalid_message'. Text `ping' is answered with text `pong' at any point;
%%     a native opcode 9 is answered with opcode 10. binary -> close 1003.
%%     Idle window closes a silent connection with 1001.
%%
%% **What this module does not do**: it does not decide who is in a room. That
%% is `webrtc_room_registry', which owns membership, the `joined'/`left'
%% broadcasts and the member monitors. The connection only says "I am here" and
%% "I am gone"; a connection killed with `exit(Pid, kill)' still produces
%% exactly one `left' because the registry's monitor fires.
%%
%% ADR-028: nothing here produces a `#broker_message{}', calls
%% `broker_queue:' / `broker_router', or keeps cursor/retention state.
-module(webrtc_conn).
-behaviour(gen_server).

-include_lib("kernel/include/logger.hrl").

%% Public entry from webrtc_listener:start_link/3
-export([start_link/3]).
%% gen_server
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-define(SERVER, ?MODULE).
-define(DEFAULT_SUBPROTOCOLS, [<<"webrtc.v1">>]).
-define(DEFAULT_AUTH_TIMEOUT_MS, 5000).
-define(DEFAULT_HANDSHAKE_READ_TIMEOUT_MS, 5000).
-define(DEFAULT_IDLE_TIMEOUT_MS, 60000).
-define(DEFAULT_MAX_FRAME_BYTES, 262144).
-define(DEFAULT_MAX_PEERS_PER_ROOM, 2).

-record(st, {
          phase = handshake :: handshake | authenticating | active | stopping,
          transport :: module() | undefined,
          socket :: gen_tcp:socket() | ssl:sslsocket() | undefined,
          buffer = <<>> :: binary(),
          %% Fragmented data message being reassembled: `{Opcode, Chunks, Size}'.
          frag :: undefined | {1 | 2, [binary()], non_neg_integer()},
          subprotocol :: binary() | undefined,
          room :: binary() | undefined,
          principal :: binary() | undefined,
          tenant :: binary() | undefined,
          username :: binary() | undefined,
          peer_id :: binary() | undefined,
          handshake_timer :: reference() | undefined,
          auth_timer :: reference() | undefined,
          idle_timer :: reference() | undefined,
          %% S12-B (ADR-032 D7): whether this connection holds a row in
          %% `connections_current'. Metrics may be off, in which case nothing
          %% was added and `connection_closed/1' must not subtract.
          counted = false :: boolean(),
          %% S12-B: node-level admission lease, taken at the upgrade and handed
          %% back by `uncount/1' -- the one function every terminate path runs.
          admission = undefined :: undefined | broker_admission:lease()
         }).

%%%===================================================================
%%% Entry
%%%===================================================================

start_link(Ref, Transport, Opts) ->
    gen_server:start_link(?SERVER, {Ref, Transport, Opts}, []).

%%%===================================================================
%%% gen_server
%%%===================================================================

init({_Ref, Transport, _Opts}) ->
    process_flag(trap_exit, true),
    {ok, #st{transport = Transport,
             counted = broker_metrics:connection_opened()}}.

handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

%% ranch transfers ownership and sends this. For TLS it is also the call that
%% completes the TLS handshake: ranch only does `transport_accept', so skipping
%% it leaves an sslsocket that rejects `setopts/2' with
%% `notsup_on_transport_accept_socket'.
handle_info({handshake, _Ref, RanchTransport, Socket, Timeout},
            #st{phase = handshake} = St) ->
    case RanchTransport:handshake(Socket, Timeout) of
        {ok, HSock} ->
            St1 = St#st{transport = RanchTransport, socket = HSock},
            case set_active(St1) of
                ok -> {noreply, arm_handshake(St1)};
                {error, Reason} -> {stop, {shutdown, {socket_error, Reason}}, St1}
            end;
        {error, Reason} ->
            %% A peer that cannot complete the TLS handshake (a plain TCP
            %% client on a wss port) never becomes a connection.
            {stop, {shutdown, {tls_handshake_failed, Reason}}, St}
    end;

handle_info({T, _S, Data}, #st{} = St) when T =:= tcp; T =:= ssl ->
    St1 = on_data(<<Data/binary>>, St),
    case St1#st.phase of
        stopping ->
            %% `stop_now/1' has already written the close frame and closed the
            %% socket; the process must now actually exit, or the room would
            %% keep the peer until some timeout and `terminate/2' would never
            %% run its `leave' (R-C2).
            {stop, normal, St1};
        _ ->
            %% `{active, once}' must be re-armed after every delivery, or the
            %% connection would receive exactly one chunk and then go quiet.
            case set_active(St1) of
                ok -> {noreply, St1};
                {error, Reason} -> {stop, {shutdown, {socket_error, Reason}}, St1}
            end
    end;

%% A relayed frame from a peer (or from `webrtc_server'). This is the whole
%% data plane: another connection already validated and addressed it.
handle_info({text, Bin}, #st{phase = active} = St) ->
    _ = send_frame(St, ws_frame:encode(1, Bin)),
    %% A signal from a same-room peer is session activity: do not close a
    %% call's responder just because it has nothing to say of its own.
    {noreply, reset_idle(St)};
handle_info({text, _Bin}, St) ->
    %% Arrives only after the room was left (a `left' broadcast racing the
    %% `leave'). Dropping it is correct: the socket is going away.
    {noreply, St};

handle_info({timeout, Ref, handshake_timeout},
            #st{phase = handshake, handshake_timer = Ref} = St) ->
    %% No Upgrade completed, so close the transport without a WS close frame.
    {stop, normal, stop_now(St)};
%% A cancelled timer (or any stale reference) is inert. This also covers a
%% message already in the mailbox when `stop_now/1' moved us out of `handshake'.
handle_info({timeout, _Ref, handshake_timeout}, St) ->
    {noreply, St};

handle_info(auth_timeout, #st{phase = authenticating} = St) ->
    %% R-C1: the design specifies close 1008 (policy violation) here, not a
    %% bare TCP close -- a signaling client must be able to tell "you were too
    %% slow to authenticate" from a network drop.
    {stop, normal, close_with(1008, St)};
handle_info(auth_timeout, St) ->
    {noreply, St};

handle_info(idle_timeout, #st{phase = active} = St) ->
    {stop, normal, close_with(1001, St)};
handle_info(idle_timeout, St) ->
    {noreply, St};

handle_info({Closed, _S}, #st{} = St) when Closed =:= tcp_closed;
                                          Closed =:= ssl_closed ->
    {stop, {shutdown, closed}, St};

handle_info({Error, _S, Reason}, #st{} = St) when Error =:= tcp_error;
                                                 Error =:= ssl_error ->
    {stop, {shutdown, {socket_error, Reason}}, St};

handle_info(broker_revocation_evict, #st{} = St) ->
    %% MQ-17 #10: a revocation names this session's principal. Close the way a
    %% server-initiated going-away does, then stop.
    {stop, normal, close_with(1001, St)};
handle_info(_Info, St) ->
    {noreply, St}.

%% R-C2: leaving is idempotent and total. A connection killed from outside
%% never reaches here -- the registry's monitor covers that case -- but this is
%% the normal path, and it is the one that must not raise.
%% All three clauses close the connection's row; each ends in a shared helper so
%% the count cannot drift between the "never joined a room" and the socket-close
%% paths.
terminate(_Reason, #st{room = undefined} = St) ->
    uncount(St);
terminate(Reason, #st{room = Room, socket = undefined} = St) ->
    webrtc_room_registry:leave(Room, self()),
    log_disconnect(St, terminate_code(Reason)),
    uncount(St);
terminate(Reason, #st{room = Room, transport = T, socket = S} = St) ->
    webrtc_room_registry:leave(Room, self()),
    _ = T:close(S),
    log_disconnect(St, terminate_code(Reason)),
    uncount(St).

uncount(#st{counted = Counted, principal = Principal} = St) ->
    ok = broker_metrics:connection_closed(Counted),
    %% MQ-17 #10: drop this session from the revocation index on every ending.
    %% Total, so the pre-auth paths (`principal = undefined') are a no-op.
    _ = broker_revocation:unregister_session(Principal, self()),
    %% S12-B (ADR-032 D7): every terminate clause funnels through here, so the
    %% admission slot is released exactly once per connection whatever path
    %% ended it.
    ok = broker_admission:release(St#st.admission),
    ok.

%% Map a gen_server terminate reason to the WebSocket close code an operator
%% would correlate against. `normal' here means the socket path already decided
%% (1000/1001/1008/1009/1002 ...); it is not re-derived, so the log carries a
%% stable `normal' rather than a guessed code.
terminate_code(normal) -> 1000;
terminate_code({shutdown, closed}) -> 1000;
terminate_code({shutdown, {socket_error, _}}) -> 1006;
terminate_code({shutdown, {tls_handshake_failed, _}}) -> 1006;
terminate_code(_) -> 1000.

code_change(_OldVsn, St, _Extra) -> {ok, St}.

%%%===================================================================
%%% Incoming bytes
%%%===================================================================

on_data(Data, #st{phase = handshake, buffer = Buf} = St) ->
    on_handshake(<<Buf/binary, Data/binary>>, St);
on_data(Data, #st{phase = P, buffer = Buf} = St)
  when P =:= authenticating; P =:= active ->
    on_frames(<<Buf/binary, Data/binary>>, St);
on_data(_Data, #st{phase = stopping} = St) ->
    St.

%%%===================================================================
%%% Handshake
%%%===================================================================

on_handshake(Bin, St) ->
    case binary:match(Bin, <<"\r\n\r\n">>) of
        nomatch ->
            case byte_size(Bin) > ws_handshake:max_handshake() of
                true ->
                    _ = send(St, <<"HTTP/1.1 431 Request Header Fields Too Large\r\n"
                                   "Connection: close\r\n\r\n">>),
                    stop_now(St);
                false ->
                    St#st{buffer = Bin}
            end;
        _ ->
            do_handshake(Bin, disarm_handshake(St))
    end.

do_handshake(Bin, St) ->
    case room_from_head(Bin) of
        {ok, Room} ->
            accept(Bin, Room, St);
        error ->
            %% R-T1: the room is the path binding; a request that names no
            %% room cannot be served, and guessing one would silently merge
            %% two unrelated sessions.
            _ = send(St, <<"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n">>),
            stop_now(St)
    end.

accept(Bin, Room, St) ->
    %% S12-B (ADR-032 D7): the upgrade is the gate. Refusing here, before the
    %% 101, means a full node answers 503 rather than completing a handshake it
    %% cannot serve.
    case admit(St) of
        {ok, St0} ->
            case ws_handshake:accept(Bin, #{supported_subprotocols => subprotocols()}) of
                {ok, Resp, Sub} ->
                    _ = send(St0, iolist_to_binary(Resp)),
                    St1 = St0#st{buffer = <<>>, subprotocol = Sub, room = Room},
                    case require_auth() of
                        true ->
                            %% R-C1: the auth window is armed the moment the
                            %% upgrade completes, so an idle unauthenticated
                            %% socket cannot sit there forever.
                            arm_auth(St1#st{phase = authenticating});
                        false ->
                            %% ADR-028 §D5 / broker_proto_webrtc_app:validate/0:
                            %% only a loopback bind may reach this branch.
                            go_active(anonymous(), St1)
                    end;
                {error, Resp} ->
                    _ = send(St0, Resp),
                    stop_now(St0)
            end;
        {error, St0} ->
            _ = send(St0, <<"HTTP/1.1 503 Service Unavailable\r\n"
                            "Retry-After: 5\r\n"
                            "Content-Length: 0\r\n"
                            "Connection: close\r\n\r\n">>),
            stop_now(St0)
    end.

admit(#st{admission = Lease} = St) when Lease =/= undefined ->
    {ok, St};
admit(St) ->
    case broker_admission:try_acquire() of
        {rejected, Why} ->
            ?LOG_WARNING("webrtc: connection refused by admission gate: ~p",
                         [Why]),
            {error, St};
        Lease ->
            {ok, St#st{admission = Lease}}
    end.

%% `/websocket/<room>' is the one documented shape (R-T1). Anything else is
%% refused rather than guessed at.
room_from_head(Head) ->
    case binary:split(Head, <<"\r\n">>) of
        [RequestLine | _] ->
            case binary:split(RequestLine, <<" ">>, [global]) of
                [<<"GET">>, Path, _Version | _] -> room_from_path(Path);
                _ -> error
            end;
        _ ->
            error
    end.

room_from_path(Path) ->
    Segments = [S || S <- binary:split(Path, <<"/">>, [global]), S =/= <<>>],
    case Segments of
        [<<"websocket">>, Room] -> {ok, Room};
        _ -> error
    end.

%%%===================================================================
%%% Frames
%%%===================================================================

on_frames(<<>>, St) ->
    St;
on_frames(Data, #st{} = St) ->
    case ws_frame:decode(Data, max_frame_bytes()) of
        {more, _Need} ->
            St#st{buffer = Data};
        {error, Reason} ->
            _ = send(St, ws_frame:encode(8, ws_frame:close_payload(
                                              close_code(Reason), <<>>))),
            stop_now(St);
        {ok, Frame, Rest} ->
            St1 = on_frame(Frame, St),
            case St1#st.phase of
                stopping -> St1;
                _ -> on_frames(Rest, St1#st{buffer = <<>>})
            end
    end.

%% ---- fragmentation ------------------------------------------------------
%%
%% `ws_frame:decode/2' validates one frame at a time; reassembly is the
%% connection's job (same split as `ws_conn'). A data frame with FIN=0 opens a
%% message, opcode 0 continues it, and the opcode of the *opening* frame decides
%% whether the reassembled message is text or binary.

on_frame(#{fin := false, opcode := Op, payload := P}, #st{} = St)
  when (Op =:= 1 orelse Op =:= 2), St#st.frag =:= undefined ->
    case byte_size(P) > max_frame_bytes() of
        true -> too_large(St);
        false -> reset_idle(St#st{frag = {Op, [P], byte_size(P)}})
    end;

on_frame(#{fin := false, opcode := 0, payload := P}, #st{frag = {Op, Acc, Size}} = St) ->
    NewSize = Size + byte_size(P),
    case NewSize > max_frame_bytes() of
        true -> too_large(St);
        false -> reset_idle(St#st{frag = {Op, [P | Acc], NewSize}})
    end;

on_frame(#{fin := true, opcode := 0, payload := P},
         #st{frag = {Op, Acc, Size}} = St) ->
    NewSize = Size + byte_size(P),
    case NewSize > max_frame_bytes() of
        true ->
            too_large(St);
        false ->
            Whole = iolist_to_binary(lists:reverse([P | Acc])),
            handle_message(Op, Whole, St#st{frag = undefined})
    end;

%% A continuation with no message in flight, and a *new* data frame while one is
%% still open, are both protocol violations.
on_frame(#{opcode := 0}, #st{frag = undefined} = St) ->
    protocol_error(1002, St);
on_frame(#{opcode := Op}, #st{frag = {_, _, _}} = St) when Op =:= 1; Op =:= 2 ->
    protocol_error(1002, St);

%% ---- ping / pong: two protocols, both supported -------------------------

on_frame(#{opcode := 1, payload := <<"ping">>}, #st{} = St) ->
    %% Upstream keepalive: a text frame whose payload is literally "ping".
    %% Answer with text "pong" (not JSON), per design §2.3.
    _ = send_frame(St, ws_frame:encode(1, <<"pong">>)),
    reset_idle(St);

on_frame(#{opcode := 9, payload := P}, #st{} = St) ->
    %% RFC 6455 §5.5.2 native ping: answer opcode 10, payload echoed.
    _ = send_frame(St, ws_frame:encode(10, P)),
    reset_idle(St);

on_frame(#{opcode := 10}, #st{} = St) ->
    %% A pong we did not ask for; harmless.
    reset_idle(St);

on_frame(#{opcode := 8, payload := Payload}, #st{} = St) ->
    %% Client close: echo the close frame with the same code, then stop. Not
    %% echoing leaves the client waiting for a reply that never comes; echoing
    %% the *client's* code (not a hard-coded 1000) is what RFC 6455 §5.5.1 asks
    %% for and what a browser's `onclose' reports.
    Code = close_code_of(Payload),
    _ = send_frame(St, ws_frame:encode(8, ws_frame:close_payload(Code, <<>>))),
    stop_now(St);

on_frame(#{opcode := 2, payload := Payload}, #st{} = St) ->
    %% R-T3: binary is a protocol decision, not a codec limitation. The
    %% default is to refuse with close 1003 (the upstream warns and ignores);
    %% `ignore' is an explicit opt-out for deployments that need it.
    case binary_frames() of
        ignore ->
            reset_idle(St);
        _ ->
            _ = byte_size(Payload),
            close_with(1003, St)
    end;

%% Any other text frame: a whole message in one frame.
on_frame(#{opcode := 1, payload := Payload}, #st{} = St) ->
    handle_message(1, Payload, St).

%% ---- whole messages ----------------------------------------------------

handle_message(1, <<"ping">>, #st{phase = Phase} = St)
  when Phase =:= authenticating; Phase =:= active ->
    %% A `ping` reassembled from fragments is still the text keepalive.
    _ = send_frame(St, ws_frame:encode(1, <<"pong">>)),
    reset_idle(St);
handle_message(1, Payload, #st{} = St) ->
    handle_text(Payload, St);
handle_message(2, _Payload, #st{} = St) ->
    %% A fragmented binary message: the same decision as a single-frame one.
    case binary_frames() of
        ignore -> reset_idle(St);
        _ -> close_with(1003, St)
    end.

handle_text(Payload, #st{phase = authenticating} = St) ->
    case decode_json(Payload) of
        #{<<"event">> := <<"authenticate">>, <<"data">> := Data}
          when is_map(Data) ->
            try_authenticate(Data, St);
        _ ->
            %% Pre-auth anything else: unauthorized, stay open for a retry.
            send_event(St, webrtc_signal:unauthorized()),
            St
    end;

handle_text(Payload, #st{phase = active} = St) ->
    case decode_json(Payload) of
        Message when is_map(Message) ->
            relay(Message, byte_size(Payload), St);
        _ ->
            log_refused(St, invalid_json),
            send_event(St, webrtc_signal:invalid_message()),
            reset_idle(St)
    end;
handle_text(_Payload, St) ->
    %% handshake / stopping phases do not take text frames
    St.

%% `to' is the only field the server reads; `event' and `data' are opaque.
%% `Bytes' is the inbound frame's payload size -- logged (never the body) so an
%% operator can see signalling volume without seeing SDP/candidate text.
relay(Message, Bytes, St = #st{room = Room, peer_id = PeerId}) ->
    case acl(Room, St) of
        allow ->
            case webrtc_dispatch:deliver(Room, Message, PeerId) of
                ok ->
                    log_relay(St, Bytes),
                    reset_idle(St);
                {error, Reason} ->
                    %% Unknown peer, peer in another room, missing/blank `to'
                    %% or `event'. One answer for all of them: the client is
                    %% told the message was not relayed, the connection stays
                    %% up (R-S5; upstream F-1 crashed the handler here).
                    log_refused(St, Reason),
                    send_event(St, webrtc_signal:invalid_message()),
                    reset_idle(St)
            end;
        deny ->
            %% No sixth event exists in the frozen set (R-S1), so a refusal
            %% reuses `invalid_message' -- no `data', no hint about what the
            %% ACL allows.
            log_refused(St, acl_denied),
            send_event(St, webrtc_signal:invalid_message()),
            reset_idle(St)
    end.

%%%===================================================================
%%% Authentication
%%%===================================================================

try_authenticate(Data, #st{} = St) ->
    Name = maps:get(<<"username">>, Data, undefined),
    Secret = maps:get(<<"password">>, Data, undefined),
    case {Name, Secret} of
        {U, P} when is_binary(U), is_binary(P) ->
            case broker_security:authenticate_conn({user_pass, U, P}) of
                {ok, Identity} ->
                    Principal = maps:get(principal, Identity),
                    case broker_security:revoked(Principal) of
                        true ->
                            %% Revoked at admission: refuse exactly as a bad
                            %% credential would, before any room is joined.
                            log_auth_failed(St#st{username = Principal}, revoked),
                            send_event(St, webrtc_signal:unauthorized()),
                            St;
                        false ->
                            %% MQ-17 #10: index this live session so a later
                            %% revocation can evict it, then re-check to close
                            %% the revoke-vs-register race window. A revoke that
                            %% lands after this recheck is caught by the
                            %% `broker_revocation_evict' handler.
                            ok = broker_revocation:register_session(Principal, self()),
                            case broker_security:revoked(Principal) of
                                true ->
                                    ok = broker_revocation:unregister_session(Principal, self()),
                                    log_auth_failed(St#st{username = Principal}, revoked_after_register),
                                    send_event(St, webrtc_signal:unauthorized()),
                                    St;
                                false ->
                                    go_active(Identity, St)
                            end
                    end;
                {error, _Reason} ->
                    log_auth_failed(St, bad_credentials),
                    send_event(St, webrtc_signal:unauthorized()),
                    St
            end;
        _ ->
            log_auth_failed(St, malformed_authenticate),
            send_event(St, webrtc_signal:unauthorized()),
            St
    end.

%% Join the room, then announce. Joining before answering is deliberate: a
%% join the ACL or `max_peers_per_room' refuses must *not* be followed by an
%% `authenticated' event that hands the client a peer_id it can never use.
go_active(#{principal := Principal, tenant_id := Tenant} = _Identity, St) ->
    Room = St#st.room,
    case acl(Room, Principal, Tenant) of
        deny ->
            log_auth_failed(St#st{username = Principal}, acl_denied),
            send_event(St, webrtc_signal:unauthorized()),
            close_with(1008, St);
        allow ->
            PeerId = mint_peer_id(),
            Opts = #{username => Principal, max_peers => max_peers_per_room()},
            case webrtc_room_registry:join(Room, PeerId, self(), Opts) of
                {ok, _Present} ->
                    send_event(St, webrtc_signal:authenticated(PeerId)),
                    St2 = St#st{phase = active,
                                peer_id = PeerId,
                                principal = Principal,
                                tenant = Tenant,
                                username = Principal,
                                auth_timer = disarm(St#st.auth_timer)},
                    log_authenticated(St2),
                    reset_idle(St2);
                {error, Reason} ->
                    %% Room full (or the impossible peer-id collision). Same
                    %% refusal shape as the ACL one: a clear event + close,
                    %% never a silent half-join.
                    log_auth_failed(St#st{username = Principal}, {join_refused, Reason}),
                    send_event(St, webrtc_signal:invalid_message()),
                    close_with(1008, St)
            end
    end.

%% ADR-028 D5: the resource shape is `action => signal' plus the room as an ACL
%% *pattern* subject only. `<<"$webrtc/room/...">>' never becomes a router
%% destination and never reaches a log body.
acl(Room, #st{principal = Principal, tenant = Tenant}) ->
    acl(Room, Principal, Tenant).

acl(Room, Principal, Tenant) ->
    broker_security:authorize(Principal, #{action => signal,
                                           tenant_id => Tenant,
                                           destination => <<"$webrtc/room/",
                                                            Room/binary>>}).

%% R-S7: the server mints the peer_id; a client can never choose its own.
%% base64(strong_rand_bytes(10)) -> 16 chars, the same shape as the upstream
%% sample (`bxCBrwyL3Ar7Nw==' is base64 of 10 random bytes).
-spec mint_peer_id() -> binary().
mint_peer_id() ->
    base64:encode(crypto:strong_rand_bytes(10)).

%% The identity an auth-free listener runs as. `require_auth => false' is only
%% legal on a loopback bind (validated at boot), so this never runs on a wide
%% bind.
%%
%% `tenant_id => undefined' on purpose: with no credential there is no identity,
%% so there is no tenant to isolate *within* -- the ACL by principal
%% (`<<"anonymous">>') is the only gate that exists, and pretending to a tenant
%% would only make `authorize/2' deny every call (`broker_security' derives a
%% principal's tenant from its user record, and an anonymous principal has none).
%% This is the same posture `mcp_dispatch' takes.
anonymous() ->
    #{principal => <<"anonymous">>,
      tenant_id => undefined}.

%%%===================================================================
%%% Timers
%%%===================================================================

%% Armed once after set_active; incoming bytes never renew this total window.
arm_handshake(#st{handshake_timer = undefined} = St) ->
    St#st{handshake_timer = erlang:start_timer(handshake_read_timeout_ms(),
                                               self(), handshake_timeout)};
arm_handshake(St) ->
    St.

disarm_handshake(#st{handshake_timer = Timer} = St) ->
    St#st{handshake_timer = disarm(Timer)}.

arm_auth(#st{auth_timer = undefined} = St) ->
    St#st{auth_timer = start(auth_timeout_ms(), auth_timeout)};
arm_auth(St) ->
    St.

reset_idle(#st{idle_timer = Old} = St) ->
    _ = cancel(Old),
    St#st{idle_timer = start(idle_timeout_ms(), idle_timeout)}.

%% Auth and idle use bare atoms with `send_after/3'; the request-head deadline
%% alone uses `start_timer/3' above so it can validate the timer reference.
%%
%% `infinity' is a legal value for `idle_timeout_ms' (the design says so) and
%% means "no idle timer at all", not "a timer that never fires".
-spec start(pos_integer() | infinity, atom()) -> reference() | undefined.
start(infinity, _Msg) -> undefined;
start(Ms, Msg) when is_integer(Ms), Ms > 0 ->
    erlang:send_after(Ms, self(), Msg).

%% `cancel/1' and `disarm/1' exist to keep the record fields typed: the timer
%% APIs return `ok | false | non_neg_integer()', none of which is a valid
%% `timer_ref()'. Only the ref is stored, so the return values are dropped.
-spec cancel(undefined | reference()) -> ok.
cancel(undefined) -> ok;
cancel(Ref) -> _ = erlang:cancel_timer(Ref), ok.

-spec disarm(undefined | reference()) -> undefined.
disarm(undefined) -> undefined;
disarm(Ref) -> _ = erlang:cancel_timer(Ref), undefined.

%%%===================================================================
%%% Observability (R-O2 / D.4)
%%%
%%% Structured, REDACTED logging only. The hard rule (design §2.7 / R-X6,
%%% docs/security.md §9): the log line carries `room', `peer_id', `username' and
%%% a byte count -- never the frame `data', never the credential, never the SDP
%%% or ICE candidate text. A signal's `data' is opaque to us and may embed
%%% credentials or internal network addresses, so only `byte_size' is logged.
%%% `traceparent' is accepted at the door by `broker_ws' (opt-in, default off)
%%% and is not re-emitted here; when a deployment wants end-to-end correlation
%%% the W3C context rides the message headers, not these connection logs.
%%%%
%%% `broker_metrics' is deliberately NOT touched (ADR-016 §16.2 frozen key set):
%%% these paths emit no metrics, so no key is added for them.
%%%===================================================================

%% Auth succeeded: the connection joined a room. No credential, no peer payload.
log_authenticated(#st{room = Room, peer_id = PeerId, username = Username}) ->
    ?LOG_INFO("webrtc_conn: authenticated room=~s peer_id=~s username=~s",
              [s(Room), s(PeerId), s(Username)]),
    ok.

%% Auth failed (bad credential / malformed authenticate frame / ACL deny).
%% The reason is a coarse atom, never the offending value.
log_auth_failed(#st{room = Room, username = Username}, Reason) ->
    ?LOG_INFO("webrtc_conn: auth_refused room=~s username=~s reason=~p",
              [s(Room), s(Username), Reason]),
    ok.

%% A signal was relayed to a same-room peer. Byte count only -- never the body.
log_relay(#st{room = Room, peer_id = PeerId}, Bytes) ->
    ?LOG_INFO("webrtc_conn: relay room=~s from=~s bytes=~b",
              [s(Room), s(PeerId), Bytes]),
    ok.

%% A signal was refused (unknown/foreign/missing `to', or an ACL deny). The
%% client-facing event is `invalid_message'; this log is for operators, and the
%% `to' is reduced to "absent" (a peer id is not logged before it exists).
log_refused(#st{room = Room, peer_id = PeerId}, Reason) ->
    ?LOG_INFO("webrtc_conn: signal_refused room=~s peer_id=~s reason=~p",
              [s(Room), s(PeerId), Reason]),
    ok.

%% The connection is leaving (close code + room/peer if known). No payload.
log_disconnect(#st{room = Room, peer_id = PeerId}, Code) ->
    ?LOG_INFO("webrtc_conn: disconnect room=~s peer_id=~s code=~b",
              [s(Room), s(PeerId), Code]),
    ok.

%% A field that is a binary once known, `undefined' before then. `~s' would
%% raise on an atom, and a logging crash must never take a connection down.
s(undefined) -> <<"-">>;
s(Bin) when is_binary(Bin) -> Bin.

%%%===================================================================
%%% Socket helpers
%%%===================================================================

send(#st{transport = T, socket = S}, Data) ->
    T:send(S, Data).

send_frame(#st{transport = T, socket = S}, Frame) ->
    T:send(S, Frame).

%% All server events are text frames (design §2.3); there is no binary event in
%% the frozen five, so there is no binary encoder here.
send_event(St, {text, Bin}) ->
    send_frame(St, ws_frame:encode(1, Bin)).

set_active(#st{transport = T, socket = S}) ->
    %% `{active, once}' keeps a slow peer from filling our mailbox; every
    %% inbound message re-arms it.
    T:setopts(S, [{active, once}, {packet, raw}, binary]).

%% Protocol violation from our own frame loop (fragmentation rules).
protocol_error(Code, St) ->
    close_with(Code, St).

too_large(St) ->
    close_with(1009, St).

close_with(Code, St) ->
    _ = send_frame(St, ws_frame:encode(8, ws_frame:close_payload(Code, <<>>))),
    stop_now(St).

stop_now(#st{transport = T, socket = S} = St) ->
    _ = case S of
            undefined -> ok;
            _ -> T:close(S)
        end,
    St#st{phase = stopping, socket = undefined, buffer = <<>>, frag = undefined,
          handshake_timer = disarm(St#st.handshake_timer)}.

%%%===================================================================
%%% Config
%%%===================================================================

subprotocols() ->
    case application:get_env(broker_proto_webrtc, subprotocols,
                             ?DEFAULT_SUBPROTOCOLS) of
        [] -> ?DEFAULT_SUBPROTOCOLS;
        List when is_list(List) -> List;
        _ -> ?DEFAULT_SUBPROTOCOLS
    end.

auth_timeout_ms() ->
    application:get_env(broker_proto_webrtc, auth_timeout_ms,
                        ?DEFAULT_AUTH_TIMEOUT_MS).

handshake_read_timeout_ms() ->
    application:get_env(broker_proto_webrtc, handshake_read_timeout_ms,
                        ?DEFAULT_HANDSHAKE_READ_TIMEOUT_MS).

idle_timeout_ms() ->
    application:get_env(broker_proto_webrtc, idle_timeout_ms,
                        ?DEFAULT_IDLE_TIMEOUT_MS).

max_frame_bytes() ->
    application:get_env(broker_proto_webrtc, max_frame_bytes,
                        ?DEFAULT_MAX_FRAME_BYTES).

max_peers_per_room() ->
    application:get_env(broker_proto_webrtc, max_peers_per_room,
                        ?DEFAULT_MAX_PEERS_PER_ROOM).

binary_frames() ->
    case application:get_env(broker_proto_webrtc, binary_frames, reject) of
        ignore -> ignore;
        _ -> reject
    end.

%% ADR-028 §D5: this app's own switch, never `broker_security.require_auth'
%% (which is a list of protocol names).
require_auth() ->
    application:get_env(broker_proto_webrtc, require_auth, true).

%%%===================================================================
%%% Wire helpers
%%%===================================================================

%% @doc Map a `ws_frame:decode/2' error to a close code.
%%
%% 1009 (message too big) is the one error that needs its own code; every other
%% decode error is a protocol violation and closes with 1002. The catch-all is
%% deliberate: `ws_frame:decode/2' is another app's function, and a future
%% error variant must still produce a clean 1002 close instead of a
%% `function_clause' crash inside the connection process.
-spec close_code(term()) -> 1002 | 1009.
close_code({payload_too_large, _, _}) -> 1009;
close_code(_) -> 1002.

%% Echo a client's close code, but never echo a reserved/invalid one: RFC 6455
%% §7.4.1 forbids sending 1005/1006/1015 and codes outside 1000..4999 on the
%% wire, so those become 1000 (normal).
close_code_of(<<Code:16, _/binary>>) when Code >= 1000, Code =< 4999,
                                          Code =/= 1005, Code =/= 1006,
                                          Code =/= 1015 ->
    Code;
close_code_of(_) ->
    1000.

decode_json(Bin) ->
    try json:decode(Bin) of
        M when is_map(M) -> M;
        _ -> not_a_map
    catch _:_ -> invalid_json
    end.
