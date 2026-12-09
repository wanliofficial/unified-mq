%% @doc One MQTT 3.1.1 connection (design §5, §7; ADR-010). gen_statem — the
%% protocol is a hand-shake-driven machine, not a request/reply loop.
%%
%% Callback mode: `handle_event_function' + `state_enter'. `awaiting_connect'
%% and `connected' share one event matrix (they differ only in the
%% first-frame gate), so the state name is a parameter rather than three copies
%% of the same `case'.
%%
%% States:
%%   awaiting_owner — started with the socket still owned by the acceptor/test
%%       helper; the only input is the `connect' event, sent after
%%       `controlling_process' completed. Touching the socket before that is
%%       `not_owner' — hence the state exists at all.
%%   awaiting_connect — armed; the first frame must be CONNECT (§3.1).
%%   connected — session live, and the dispatcher is the pull loop inside this
%%       process (K9: a positioned `{broker_deliver, ...}' is a WAKE; cursor/2
%%       is the only read position (J6)).
%%
%% Hard contracts staked here: PUBACK only after the fsync append returned,
%% dispatch after that and never rolled back (R1a, §5.1(e)/(f)); §4.8 delivery
%% QoS = min(message publish level, max QoS of the subscriptions that HIT);
%% `mqtt_max_qos' derived from the backend capability at CONNECT (E2) and
%% executed at SUBACK/PUBLISH (E12); §4.5's rejection posture (MQTT 5 -> CONNACK
%% 0x87, QoS2/over-max PUBLISH -> close without ack, retain -> strip and log,
%% Will -> ignore and log); takeover through attach/3's `{ok, PrevPid}' with the
%% K10 pid guard as backstop.
%%
%% Stopping: a peer that broke the protocol or got refused is a fact of life and
%% stops with reason `normal' (the `log/3' call carries the detail) — otherwise
%% every fuzz case and every wrong password would print a crash report. Reasons
%% that are OUR fault (`{setopts_failed, _}', `{append_failed, _}') keep their
%% tuple so the supervisor log shows them.
-module(mqtt_conn_fsm).
-behaviour(gen_statem).

-export([start_link/2, takeover_target/2, owner_part/1]).
-export([init/1, callback_mode/0, handle_event/4, terminate/3, code_change/4]).

-include("mqtt_frame.hrl").
-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-record(st, {socket,
             %% S8: which module carries this connection's bytes. Defaults to
             %% the plain/TLS socket one, so every existing caller (the CT
             %% helper included) keeps working without naming a transport.
             transport = mqtt_transport_tcp :: mqtt_transport:t(),
             opts = #{},
             buf = <<>>,
             poll_ref = undefined,
             snapshot_ref = undefined,
             round_ref = undefined,
             ka_ref = undefined,           %% {Ref, TRef} | undefined
             partitions = [],
             max_qos = 2,                  %% effective, capability-derived (E2)
             principal = undefined,
             tenant_id = <<"default">>,
             client_id = undefined,
             owner_part = undefined,       %% Plan 2: 本会话的会话分区（整数）| undefined
             owner_node = undefined,       %% Plan 2: 该分区的 owner 节点 | undefined
             owner_epoch = 0,              %% Plan 3 (gap #3): 上次见到的分区配置 epoch
             keepalive_ms = 0,
             attached = false,
             %% S12-B (ADR-032 D7): this connection's node-level admission
             %% lease. Held for the life of the connection and handed back in
             %% `terminate/2'; `undefined' means nobody asked (a unit test that
             %% drives the FSM directly), which is why the release is optional.
             admission = undefined :: undefined | broker_admission:lease(),
             persist = false,              %% = not clean_session (§4.2)
             round_no = 0,
             next_pid = 1,
             pending = #{},                %% Pid => {[SubRef], {Partition, Offset}}
                                           %%      | {retained, Topic}
             pending_qos = #{},            %% Pid => 1 | 2 (the delivery level)
             released = #{},               %% Pid => true, QoS2 in PUBREL stage
             received = #{},               %% Pid => true, inbound QoS2 awaiting PUBREL
             retained_queue = [],          %% [{Topic, Msg, QoS}] owed after SUBACK
             pending_rev = #{},            %% {Partition, Offset} => Pid
             sent = #{},                   %% Pid => true, SENT BY THIS CONNECTION
             sent_at = #{},                %% Pid => monotonic us, for ack_latency_us
             retry_reported = #{},         %% Pid => true, timeout already told to the worker
             will = undefined,             %% #{topic, payload, qos, retain} | undefined
              will_gen = 1 :: pos_integer(),
             counted = false,              %% this conn's row in connections_current
             inflight_dirty = false,
             %% S2-G: this connection's last reported contribution to the
             %% cross-process `conn_mailbox_len' / `conn_inflight' gauges.
             reported_mailbox = 0 :: non_neg_integer(),
             reported_inflight = 0 :: non_neg_integer(),
             %% S2.5 (ADR-017): the negotiated MQTT level. `undefined' before
             %% CONNECT (decode/1's `auto' is legal for exactly one frame).
             proto_level = undefined :: undefined | 3 | 4 | 5,
             %% MQ-04: the Topic Alias Maximum the broker ANNOUNCED in this
             %% connection's CONNACK (env `mqtt_topic_alias_maximum'). It is the
             %% upper bound for an INBOUND alias the client may send (§3.3.2.3.4
             %% MQTT-3.3.2-9). 0 = feature off: any inbound alias is 0x94.
             topic_alias_max = 0 :: non_neg_integer(),
             %% MQ-04 §3.3.2.3.4: the Topic Alias Maximum the CLIENT announced in
             %% its own CONNECT (property 0x22). It is the upper bound for the
             %% OUTBOUND aliases the broker sends (MQTT-3.3.2-11): 0 or absent
             %% means the client never offered one, so the broker sends no alias
             %% at all. `peer_alias_max' is independent of `topic_alias_max'.
             peer_alias_max = 0 :: non_neg_integer(),
             %% MQ-04 §3.3.2.3.4: the alias<->topic maps. `alias_in' is
             %% client-defined (inbound resolution); `alias_out' is broker-
             %% allocated (outbound generation). Both are CONNECTION-LIFETIME
             %% state only (§3.3.2.3.4 MQTT-3.3.2-7: mappings MUST NOT be carried
             %% forward between Network Connections), so neither is persisted
             %% into the session blob. 0 is never a valid alias (MQTT-3.3.2-8).
             alias_in = #{} :: #{pos_integer() => binary()},
             alias_out = #{} :: #{binary() => pos_integer()},
             next_alias_out = 1 :: 1..65535,
             session_expiry = 0 :: non_neg_integer(),   %% seconds, v5 only
             receive_maximum = 65535 :: pos_integer(),  %% peer's outbound window
             max_packet_size = undefined :: undefined | pos_integer(),
             sub_ids = #{} :: #{binary() => pos_integer()},
             %% §3.8.3.1 No Local / Retain As Published per real filter; the
             %% Retain Handling option acts only at subscribe time.
             sub_flags = #{} :: #{binary() => {0 | 1, 0 | 1}},
             %% ref -> real filter, so a QoS 0 push (which names refs, not
             %% filters) can apply No Local exactly instead of guessing.
             sub_refs = #{} :: #{term() => binary()},
             %% MQ-05 (spec §3.4): enhanced-auth handshake state. While in the
             %% `awaiting_auth' substate these hold the method + the opaque
             %% per-method AuthState returned by broker_auth:initiate/3, plus the
             %% deadline of the handshake. `undefined' outside a handshake.
             auth_method = undefined :: undefined | binary(),
             auth_state = undefined :: undefined | term(),
             auth_deadline = undefined,    %% {Ref, TRef} | undefined
             %% MQ-05: the CONNECT that started the handshake, stashed so the
             %% attach tail (connect_success/2) can run after it completes.
             auth_connect = undefined :: undefined | #connect{},
             %% MQ-06 (spec §3.1): the client asked for request/response info
             %% (CONNECT flag) and the broker has a configured Response
             %% Information to hand back. Both must hold for the CONNACK to
             %% carry response_information. `undefined' = not requested or not
             %% configured (no property emitted, zero regression).
             response_info_requested = false :: boolean(),
             response_information = undefined :: undefined | binary()}).

%%%_* API ---------------------------------------------------------------------

start_link(Socket, Opts) ->
    gen_statem:start_link(?MODULE, {Socket, Opts}, []).

%%%_* gen_statem --------------------------------------------------------------

callback_mode() -> [handle_event_function, state_enter].

init({Socket, Opts}) ->
    Transport = maps:get(transport, Opts, mqtt_transport_tcp),
    {ok, awaiting_owner, #st{socket = Socket, opts = Opts, transport = Transport}}.

%% -- state entry: the poll sentinel and the keepalive timer live only in
%% `connected'; entering it is the first moment a session can lose a wakeup.
handle_event(enter, _Old, awaiting_owner, D) -> {keep_state, D, []};
handle_event(enter, _Old, awaiting_connect, D) -> {keep_state, D, []};
%% MQ-05: entering the substate is a no-op for the timers; the AUTH round trip
%% itself is driven by the peer's next frame.
handle_event(enter, _Old, awaiting_auth, D) -> {keep_state, D, []};
handle_event(enter, _Old, connected, D) ->
    {keep_state, arm_poll(connected, ka_arm(connected, D)), []};

%% -- the socket handoff (T12's ranch on_accept / the test helper's `! connect')
%% No event-type guard: a plain `Pid ! connect' from another process is an
%% `info' event to gen_statem (only `gen_statem:cast/2' wraps into `$gen_cast'),
%% and ranch's side may hand over with either. The state machine is the gate.
handle_event(_Et, connect, awaiting_owner, #st{socket = Sock} = D) ->
    arm_socket(Sock, D);
%% ranch 2.x calls `ranch_protocol:start_link/3' BEFORE it owns the connection
%% socket, then transfers control and sends this message. The conn is started by
%% `mqtt_conn_sup:start_conn/2' with no socket (T12), so this is where it first
%% becomes safe to touch it -- the same point the test helper reaches with
%% `connect' after its own `controlling_process'.
%%
%% The message carries ranch's OWN transport module (`ranch_tcp' / `ranch_ssl'),
%% not our `mqtt_transport': the two are different layers. ranch only does
%% `transport_accept' for TLS, so `handshake/2' is the no-op that returns the
%% socket for TCP and the call that actually completes the TLS handshake for
%% SSL -- without it the first `ssl:setopts' fails `notsup_on_transport_accept
%% _socket'. The socket it returns (unchanged for TCP, the sslsocket for TLS)
%% becomes the handle every later `mqtt_transport' callback uses.
handle_event(_Et, {handshake, _Ref, RanchTransport, Sock, Timeout}, awaiting_owner, D) ->
    case RanchTransport:handshake(Sock, Timeout) of
        {ok, HSock} ->
            arm_socket(HSock, D#st{socket = HSock});
        {error, Reason} ->
            log(warning, "transport handshake failed ~p", [Reason]),
            {stop, normal, D}
    end;

%% -- transport death is legal in every live state, and it is no longer a
%% `handle_event' clause of its own: `closed' / `{error, _}' arrive through the
%% transport's `decode_msg/2' in `event/3' below, so every transport (TCP, TLS,
%% WebSocket, QUIC) reaches the same shutdown path.

%% -- anything before the handoff cannot be served (no socket ownership yet)
handle_event(_Et, Content, awaiting_owner, D) ->
    log(warning, "event before socket handoff: ~p", [Content]),
    {keep_state, D};

%% Plan 2 §6: owner 节点死亡且正是本会话的 owner → claim 该分区（本节点持连），
%% 就地续传（无新 CONNECT/CONNACK）。仅在 session_replication 开、且 owner_node
%% 匹配本死亡节点时动作；否则透传给后续子句（不吞普通事件）。
%%
%% 必须放在 S8 catch-all 之前：`erlang:monitor_node/2' 投递的 `{nodedown,Node}' /
%% `{nodeup,Node}' 是普通 info 消息（`handle_event_function' 下 EventType = info），
%% 否则会落入 transport:decode_msg/2 的 `other' 分支被当成未知事件记录。
%% guard `#st{owner_node = Node}' 且 `Node =/= undefined' 保证只拦本会话 owner
%% 的那次 nodedown；body 内再用 takeover_target/2 显式断言该意图（可单测）。
handle_event(_Et, {nodedown, Node}, _StateName,
             #st{owner_node = Node, owner_part = P, client_id = ClientId} = D)
  when Node =/= undefined, is_integer(P) ->
    true = takeover_target(D#st.owner_node, Node),
    case application:get_env(broker_cluster, session_replication, false) of
        true ->
            %% owner 节点死亡：本节点持连，抢占该分区所有权。owner 死亡是集群事件，
            %% 本地 attachment（?ATTACHMENTS，本 pid）与本地 worker 未死，无需 re-attach；
            %% claim 成功后生产者不再被 authorize_append fence，加上周期 poll tick
            %% （arm_poll，约 1s 兜底）拉取积压，投递自行恢复。
            Epoch = try case broker_cluster:epoch(P) of
                            {ok, E} when is_integer(E) -> E + 1;
                            _ -> 1
                        end
                    catch _:_ -> 1 end,
            try broker_cluster:claim(P, node(), Epoch) of
                {ok, _} ->
                    log(info, "takeover: claimed partition ~p for ~p",
                        [P, ClientId]),
                    {keep_state, D#st{owner_node = node()}};
                Other ->
                    %% claim 失败（stale_epoch / no_replica / 应用不可达）：保持连接
                    %% （透明性优先），记录告警，不乐观翻 owner_node。
                    log(warning, "takeover claim failed for partition ~p: ~p",
                        [P, Other]),
                    {keep_state, D}
            catch
                _:_ -> %% claim 抛出（应用不可达 / 内部错误）：同上，保持连接。
                    log(warning, "takeover claim raised for partition ~p", [P]),
                    {keep_state, D}
            end;
        _ ->
            {keep_state, D}
    end;
%% Plan 2 §6: owner flap 恢复时的 `{nodeup,_}' 噪声必须吞掉（no-op）——不重新装
%% monitor、不做 re-attach（那需要一次全新 CONNECT）。严格放在 catch-all 之前。
handle_event(_Et, {nodeup, _Node}, _StateName, D) ->
    {keep_state, D};

%% S8: before the state matrix sees an event, the transport gets a look at it.
%% `{tcp,...}' / `{ssl,...}' / `{quic,...}' are transport-shaped, and each
%% implementation knows its own shapes; anything it does not claim (`other') is
%% an ordinary event -- a `broker_deliver', a poll tick, a `connect' handoff --
%% and takes the same path it always did.
handle_event(_Et, Content, StateName, D0) ->
    case (D0#st.transport):decode_msg(Content, D0#st.socket) of
        {data, Data} ->
            transport_data(Data, StateName, D0);
        closed ->
            {stop, normal, D0};
        {error, Reason} ->
            log(warning, "socket error ~p", [Reason]),
            {stop, normal, D0};
        other ->
            dispatch(Content, StateName, D0)
    end.

%% Incoming bytes: buffer, decode as many frames as are complete, then re-arm.
%% Exactly one re-arm per delivery, including the path that consumed several
%% frames -- arming per frame would deliver the same buffer twice.
transport_data(Data, StateName, #st{buf = Buf} = D0) ->
    broker_metrics:inc(bytes_in, byte_size(Data)),
    D = D0#st{buf = <<Buf/binary, Data/binary>>},
    case tcp_frames(D, StateName) of
        {state, S, D1} ->
            %% `{keep_state, _}' would DISCARD the state `S' the frame loop just
            %% moved into -- a CONNECT that lands in the same delivery as its
            %% CONNACK reply would be followed by a PINGREQ while the machine
            %% still believed it was in `awaiting_connect'. `next_state' is what
            %% the pre-S8 code returned, and it is what makes the entered state
            %% real.
            {next_state, S, ka_arm(S, active_once(D1))};
        {stop, Reason, D1} ->
            {stop, Reason, D1}
    end.

dispatch(Content, StateName, D0) ->
    case event(Content, StateName, D0) of
        {state, StateName, D1} ->
            %% Any processed event re-arms the poll sentinel -- whose tick just
            %% cleared its own ref, so re-arming here is the only thing that
            %% keeps a quiet connection from falling asleep for good. The
            %% keepalive deadline is NOT re-armed here: `transport_data/3'
            %% owns that, see ka_arm/2.
            {keep_state, arm_poll(StateName, D1)};
        {state, NextState, D1} ->
            {next_state, NextState, D1};
        {stop, Reason, D1} ->
            {stop, Reason, D1}
    end.

%%%_* Event matrix ------------------------------------------------------------

event(connect, awaiting_connect, D) ->
    %% duplicated handoff: the socket is already armed
    {state, awaiting_connect, D};
event({new_messages, _P, _From, _To}, StateName, D) ->
    %% J6: a wake, nothing more -- the range in it is not a delivery contract.
    wake(StateName, D);
event({broker_deliver, _ClientId, _MaxQoS, Refs, {undefined, undefined, Msg}},
      connected, D) ->
    %% K9: the only real push. QoS0 publishes never enter the log (§4.4), so
    %% there is no offset to pull and no ack to wait for: sending at QoS1 here
    %% would strand a pending entry keyed by `undefined'.
    %% §3.8.3.1: a No Local subscription of THIS connection must not receive
    %% its own publishes back, so a push whose only causes are such
    %% subscriptions is dropped (the refs name exactly which subs matched).
    case push_wanted(Refs, Msg, D) of
        true ->
            note_delivery(Msg),
            {AliasProps, D1} = maybe_alias(Msg#broker_message.destination, D),
            {state, connected,
             send_frame(publish_bin(0, 0, 0, Msg, undefined, AliasProps, D1), D1)};
        false ->
            {state, connected, D}
    end;
event({broker_deliver, _ClientId, _MaxQoS, _Refs, {_P, _O, _Msg}}, StateName, D) ->
    %% a wake for a durable position; the tuple's Msg is not read -- the pull
    %% loop is the only reader (J6/K9).
    wake(StateName, D);
event({broker_redeliver, shared, _SubRef, _P, _O}, StateName, D) ->
    %% The worker released a shared offset back to the pool; the claim that
    %% follows decides who reads it, so this member only needs to run a round.
    wake(StateName, D);
event({broker_redeliver, _Kind, SubRef, P, O}, connected, D) ->
    redeliver(SubRef, P, O, D);
event({broker_redeliver, _Kind, _SubRef, _P, _O}, StateName, D) ->
    {state, StateName, D};
event({mqtt_takeover, NewPid}, _StateName, D) ->
    %% §4.3: we are the old connection. Close WITHOUT writing the blob -- the
    %% new conn owns the session now, and a stale blob behind it would
    %% resurrect our view of the world on the next reconnect.
    log(info, "taken over by ~p", [NewPid]),
    {stop, takeover, D};
event({poll_t, Ref}, connected, #st{poll_ref = Ref} = D) ->
    pull_round(remap_if_partition_moved(D#st{poll_ref = undefined}));
event({poll_t, _Stale}, StateName, D) ->
    {state, StateName, D};
event({round_t, Ref}, connected, #st{round_ref = Ref} = D) ->
    pull_round(D#st{round_ref = undefined});
event({round_t, _Stale}, StateName, D) ->
    {state, StateName, D};
event({snapshot_t, Ref}, StateName, #st{snapshot_ref = Ref} = D) ->
    {state, StateName, snapshotted(D#st{snapshot_ref = undefined})};
event({snapshot_t, _Stale}, StateName, D) ->
    {state, StateName, D};
event({ka_t, Ref}, _StateName, #st{ka_ref = {Ref, _}} = D) ->
    log(warning, "keepalive timeout (client_id=~p)", [D#st.client_id]),
    {stop, normal, D#st{ka_ref = undefined}};
event({ka_t, _Stale}, StateName, D) ->
    {state, StateName, D};
%% MQ-05: the handshake deadline elapsed without the client answering the
%% challenge. Drop the connection -- a client stuck mid-handshake is not served.
event({auth_t, Ref}, _StateName, #st{auth_deadline = {Ref, _}} = D) ->
    log(warning, "auth handshake timed out (client_id=~p)", [D#st.client_id]),
    {stop, normal, D#st{auth_deadline = undefined}};
event({auth_t, _Stale}, StateName, D) ->
    {state, StateName, D};
event(#connect{} = C, awaiting_connect, D) ->
    handle_connect(C, D);
%% A response to our outstanding challenge: continue the handshake. One
%% successful round consumes the handshake (AuthState is then dropped).
event(#auth{} = A, awaiting_auth, #st{auth_method = Method,
                                      auth_state = AuthState} = D0) ->
    handle_auth_response(A, Method, AuthState, D0);
%% §3.15: re-authentication on an established connection. Success -> AUTH 0x00;
%% failure -> DISCONNECT 0x9C (Not authorized), then close.
event(#auth{props = Props}, connected, D) ->
    handle_reauth(Props, D);
event(#publish{qos = QoS, topic = Topic}, connected, #st{max_qos = Max} = D)
  when QoS > Max ->
    %% §3.3.4 + E12: close, no ack. On a session whose effective max is 0 or 1
    %% this is a PUBLISH above the granted level; §4.5's posture is to close
    %% without acking rather than silently downgrade.
    broker_metrics:inc(protocol_errors),
    log(warning, "mqtt_qos_above_max: qos=~p max=~p topic=~p",
        [QoS, Max, Topic]),
    {stop, normal, D};
event(#publish{} = P, connected, D) ->
    handle_publish(P, D);
event(#subscribe{} = S, connected, D) ->
    handle_subscribe(S, D);
event(#unsubscribe{} = U, connected, D) ->
    handle_unsubscribe(U, D);
event(#puback{packet_id = Pid}, connected, D) ->
    handle_puback(Pid, D);
event(#pubrec{packet_id = Pid}, connected, D) ->
    handle_pubrec(Pid, D);
event(#pubrel{packet_id = Pid}, connected, D) ->
    handle_pubrel(Pid, D);
event(#pubcomp{packet_id = Pid}, connected, D) ->
    handle_pubcomp(Pid, D);
event(#ping{kind = req}, connected, D) ->
    {state, connected, send_frame(enc(#ping{kind = resp}, D), D)};
event(#disconnect{}, connected, D) ->
    %% §3.14: a normal disconnect DISCARDS the Will (ADR-018 §18.1). Clearing
    %% it here is what tells terminate/3 "clean goodbye": the stop reason stays
    %% `normal', because a client saying goodbye is not a supervisor event.
    log(info, "client disconnect (client_id=~p)", [D#st.client_id]),
    {stop, normal, D#st{will = undefined}};
event(broker_revocation_evict, _StateName, D) ->
    %% MQ-17 #10: `broker_revocation:revoke/2' sends this to every live session
    %% of the revoked principal. Deliberately state-independent: evicting a
    %% connection is legal whatever it was doing.
    evict_self(D);
event(Frame, awaiting_connect, D) when is_tuple(Frame) ->
    %% §3.1: a frame before CONNECT is a protocol violation, not a retryable
    %% condition -- the stream position is unknown to us.
    broker_metrics:inc(protocol_errors),
    log(warning, "first frame is not CONNECT: ~p", [element(1, Frame)]),
    {stop, normal, D};
event(#connect{}, connected, D) ->
    broker_metrics:inc(protocol_errors),
    log(warning, "CONNECT on an established session", []),
    {stop, normal, D};
event(Other, StateName, D) ->
    broker_metrics:inc(protocol_errors),
    log(warning, "unexpected event in ~p: ~p", [StateName, Other]),
    {state, StateName, D}.

%% The decoder's version window: `auto' until CONNECT settles it (the only
%% legal pre-CONNECT frame carries its own level), then the negotiated one.
decode_vsn(#st{proto_level = 5}) -> 5;
decode_vsn(#st{proto_level = 4}) -> 4;
%% MQ-16: MQTT 3.1 shares 3.1.1's post-CONNECT frame shape byte-for-byte, so a
%% settled 3.1 connection decodes exactly like 3.1.1 (the only 3.1-specific
%% bytes are inside CONNECT, which carries its own protocol name/level).
decode_vsn(#st{proto_level = 3}) -> 4;
decode_vsn(_) -> auto.

%%%_* TCP framing ---------------------------------------------------------------

%% Drain every whole frame the buffer holds. Frames arriving after CONNECT was
%% answered (MQTT allows pipelining SUBSCRIBE behind it) are dispatched through
%% the same loop with the new state name.
tcp_frames(#st{buf = Buf} = D, StateName) ->
    try mqtt_frame:decode(Buf, decode_vsn(D)) of
        {ok, Frame, Rest} ->
            case inbound_size_ok(byte_size(Buf) - byte_size(Rest), D) of
                true ->
                    case event(Frame, StateName, D#st{buf = Rest}) of
                        {state, S1, D1} -> tcp_frames(D1, S1);
                        {stop, Reason, D1} -> {stop, Reason, D1}
                    end;
                false ->
                    %% S2.5 (ADR-017 §17.3): a packet over the server cap is a
                    %% disconnect, never a partial read and never an ack. The
                    %% frame is already whole in the buffer; refusing it here is
                    %% what keeps a 100 MiB PUBLISH from reaching the log.
                    broker_metrics:inc(mqtt_packet_too_large),
                    log(warning, "packet over cap: ~p bytes, limit ~p",
                        [byte_size(Buf) - byte_size(Rest),
                         opt(mqtt_max_packet_size, 0, D)]),
                    {stop, normal, D}
            end;
        {more, _} ->
            {state, StateName, D};
        {error, Reason} ->
            broker_metrics:inc(frame_decode_errors),
            decode_error(Reason, StateName, D)
    catch
        Class:Reason ->
            %% decode/1 promises never to crash; if that ever breaks, the
            %% connection dies and the codec's suite says why.
            broker_metrics:inc(frame_decode_errors),
            {stop, {decode_crashed, {Class, Reason}}, D}
    end.

%% §4.5's version posture is fed by the codec's distinct reasons: an unknown
%% protocol level has no frame shape we can safely serve, so it is refused.
%%
%% ADR-017 §17.4: a level >= 5 client parses CONNACK as
%% `flags|reason|properties-length', so it gets the v5 shape with 0x84
%% (Unsupported Protocol Version). 3.1.1 and older get the historical 4-byte
%% shape with 0x01. S2.5 accepts level 5, so the old 0x87 refusal is gone.
decode_error({unsupported_protocol_version, Other}, awaiting_connect, D)
  when Other >= 5 ->
    log(warning, "unsupported protocol level ~p", [Other]),
    {stop, normal, send_frame(<<16#20, 3, 0, 16#84, 0>>, D)};
decode_error({unsupported_protocol_version, Other}, awaiting_connect, D) ->
    log(warning, "unsupported protocol level ~p", [Other]),
    refuse(1, D);
decode_error({unsupported_protocol, Name}, awaiting_connect, D) ->
    log(warning, "unsupported protocol name ~p", [Name]),
    refuse(1, D);
decode_error(Reason, _StateName, D) ->
    broker_metrics:inc(protocol_errors),
    log(warning, "malformed packet ~p", [Reason]),
    {stop, normal, D}.

%% The one arming point: both handoffs (the test helper's `connect' after its
%% own `controlling_process', and ranch's `{handshake, ...}') end up here.
arm_socket(Sock, #st{transport = T} = D) when Sock =/= undefined ->
    case T:arm_once(Sock) of
        ok -> {next_state, awaiting_connect, D};
        {error, Reason} -> {stop, {setopts_failed, Reason}, D}
    end.

active_once(#st{transport = T, socket = Sock} = D) ->
    _ = T:arm_once(Sock),
    D.

%%%_* CONNECT -----------------------------------------------------------------

handle_connect(#connect{client_id = <<>>, proto_level = Level}, D0) ->
    %% §3.1.3.1: an empty ClientID is representable on the wire; this S1 session
    %% table is keyed by it, so it is rejected rather than given a generated id
    %% (that would make "who owns this session" unanswerable).
    %% ADR-017 §17.4: remember the client's level *before* refusing, otherwise
    %% a v5 CONNECT gets a 3.1.1-framed CONNACK and the real client reports a
    %% malformed packet instead of reading reason 0x85.
    log(warning, "identifier rejected (empty client_id)", []),
    refuse(2, D0#st{proto_level = Level});
handle_connect(#connect{proto_level = Level} = C, D0) ->
    %% MQ-16 (§2.2.2.6): MQTT 3.1 requires a ClientID of 1-23 characters, counted
    %% in Unicode code points (the spec says "characters" and the codec already
    %% guarantees valid UTF-8). Over 23 is rejected with CONNACK rc=2 rather than
    %% a silent drop. The empty case (the 1-23 lower bound) is handled by the
    %% clause above; 3.1.1/5.0 have no such limit, so the guard is a no-op for
    %% them.
    case Level =:= 3 andalso
         length(unicode:characters_to_list(C#connect.client_id)) > 23 of
        true ->
            log(warning, "identifier rejected (MQTT 3.1 client_id > 23 characters)", []),
            refuse(2, D0#st{proto_level = 3});
        false ->
            connect_body(C, D0)
    end.

%% The shared CONNECT tail (version negotiation already done): the negotiated
%% version and CONNECT-level properties become connection state before
%% authentication, so a v5 refusal is framed the way that client parses CONNACK.
connect_body(#connect{proto_level = Level} = C, D0) ->
    Props = C#connect.props,
    D0a = D0#st{client_id = C#connect.client_id, proto_level = Level,
                session_expiry = maps:get(session_expiry_interval, Props, 0),
                receive_maximum = maps:get(receive_maximum, Props, 65535),
                max_packet_size = maps:get(maximum_packet_size, Props, undefined),
                topic_alias_max = opt(mqtt_topic_alias_maximum, 0, D0),
                response_info_requested =
                    maps:get(request_response_information, Props, 0) =:= 1,
                response_information = opt(mqtt_response_information, undefined, D0),
                %% §3.3.2.3.4 MQTT-3.3.2-11: what the client can receive, read off
                %% the CONNECT property; absent means 0, i.e. no outbound alias.
                peer_alias_max = maps:get(topic_alias_maximum, Props, 0)},
    %% S12-B (ADR-032 D7): the node-level admission gate, asked before any
    %% per-connection work so an over-capacity CONNECT costs a CONNACK and
    %% nothing else. It sits after `proto_level' is in state because the refusal
    %% is framed for the client's version -- 3 "Server unavailable" in 3.1.1,
    %% 0x89 "Server busy" in v5.
    case admit(D0a) of
        {ok, D0b} ->
            case handle_auth_method(C, D0b) of
                {error, Code, D} ->
                    refuse(Code, D);
                {ok, D1} ->
                    connect_success(C, D1);
                %% MQ-05: a challenge was just sent, so the connection is now in
                %% `awaiting_auth' and the event matrix owns the next step.
                {state, _Next, _D1} = Awaiting ->
                    Awaiting
            end;
        {error, Code, D0b} ->
            refuse(Code, D0b)
    end.

%% MQ-05 (spec §3.4): a v5 CONNECT naming an authentication_method is routed to
%% the enhanced-auth framework instead of the synchronous username/password
%% path. initiate/3 either resolves straight away (-> the same success tail as the
%% synchronous path) or issues a challenge (-> send AUTH 0x18, enter the
%% awaiting_auth substate). A CONNECT with no method never reaches here.
handle_auth_method(#connect{props = Props} = C, #st{proto_level = 5} = D0) ->
    case maps:get(authentication_method, Props, undefined) of
        undefined ->
            authenticate(C, D0);
        Method when is_binary(Method) ->
            Ctx = auth_ctx(C, D0),
            case broker_auth:initiate(Method, maps:get(authentication_data, Props, undefined), Ctx) of
                {ok, Principal, _Ctx2} ->
                    %% The method resolved in one round: run the normal success
                    %% tail with the principal it produced.
                    D1 = D0#st{max_qos = effective_max_qos(opt(mqtt_max_qos, 1, D0)),
                               keepalive_ms = clamp_keepalive(C#connect.keep_alive, D0),
                               principal = Principal,
                               tenant_id = broker_security:tenant_id(Principal)},
                    connect_success(C, D1);
                {continue, Challenge, AuthState} ->
                    send_auth_continue(Method, Challenge,
                                       D0#st{auth_method = Method,
                                             auth_state = AuthState,
                                             auth_connect = C});
                {error, _} ->
                    refuse(16#86, D0)   %% Not authorized
            end
    end;
handle_auth_method(_C, D0) ->
    authenticate(_C, D0).

%% The client's answer to our outstanding challenge. One successful round runs
%% the same attach tail as a synchronous CONNECT (CONNACK + session); a further
%% challenge re-sends AUTH 0x18 (multi-round); failure refuses 0x86.
handle_auth_response(#auth{props = Props}, Method, AuthState, D0) ->
    RespData = maps:get(authentication_data, Props, undefined),
    case broker_auth:continue(Method, AuthState, RespData) of
        {ok, Principal, _Ctx2} ->
            D1 = D0#st{auth_method = undefined, auth_state = undefined,
                       auth_deadline = cancel_auth(D0#st.auth_deadline),
                       max_qos = effective_max_qos(opt(mqtt_max_qos, 1, D0)),
                       principal = Principal,
                       tenant_id = broker_security:tenant_id(Principal)},
            %% The handshake is done; the CONNECT that started it is still in
            %% force, so run the same attach tail as a normal CONNECT.
            connect_success(D0#st.auth_connect, D1);
        {continue, Challenge2, AuthState2} ->
            send_auth_continue(Method, Challenge2,
                               D0#st{auth_state = AuthState2});
        {error, _} ->
            refuse(16#86, D0)
    end.

%% In-session re-auth (§3.15): success replies AUTH 0x00, failure DISCONNECT
%% 0x9C. An AUTH with no method is a tolerated no-op.
handle_reauth(Props, D) ->
    case maps:get(authentication_method, Props, undefined) of
        undefined ->
            {state, connected, D};
        Method when is_binary(Method) ->
            Data = maps:get(authentication_data, Props, undefined),
            Ctx = #{client_id => D#st.client_id, proto_level => D#st.proto_level},
            case broker_auth:reauth(Method, Ctx, Data) of
                {ok, _Ctx2} ->
                    {state, connected,
                     send_frame(enc(#auth{reason_code = 0,
                                         props = #{authentication_method => Method}}, D), D)};
                {error, _} ->
                    protocol_error(16#9C, "re-authentication failed", D)
            end
    end.

%% The context handed to an auth method: enough for it to derive the principal's
%% tenant and to log, without leaking the socket.
auth_ctx(#connect{client_id = ClientId}, #st{proto_level = Level}) ->
    #{client_id => ClientId, proto_level => Level}.

%% AUTH 0x18 (Continue authentication) carrying the method + the challenge.
%% The event matrix speaks `{state, StateName, D}', so that is the shape here --
%% `transport_data/3' turns it into the `next_state' the callback needs.
send_auth_continue(Method, Challenge, #st{proto_level = 5} = D) ->
    AProps = #{authentication_method => Method,
               authentication_data => Challenge},
    D1 = send_frame(enc(#auth{reason_code = 16#18, props = AProps}, D), D),
    {state, awaiting_auth, arm_auth_timeout(D1)}.

%% MQ-05: the enhanced-auth handshake gets its own deadline, separate from the
%% keepalive (which is not armed until the session is live). On expiry the
%% connection is dropped -- a client that never answers the challenge is stuck.
arm_auth_timeout(#st{auth_deadline = undefined} = D) ->
    Ms = opt(mqtt_auth_timeout_ms, 30000, D),
    Ref = make_ref(),
    D#st{auth_deadline = {Ref, erlang:send_after(Ms, self(), {auth_t, Ref})}};
arm_auth_timeout(D) ->
    D.

cancel_auth(undefined) -> undefined;
cancel_auth({_Ref, TRef}) -> _ = erlang:cancel_timer(TRef), undefined.

%% The success tail shared by the synchronous path and the one-shot method path.
%% Extracted verbatim from the old `{ok, D1} ->' branch of handle_connect/2.
connect_success(#connect{clean_session = Clean0} = C, D1) ->
    Clean = Clean0 =:= 1,
    %% §3.1.3.2.2: a new Network Connection for this ClientID cancels a
    %% Will that is waiting out its Will Delay Interval. That is now
    %% done by the generation bump in `attach_session/4' (which calls
    %% `mqtt_will_server:adopt/1' after `broker_subscription:attach/3'),
    %% so a parked Will from an older generation is invalidated by
    %% generation, not just cleared.
    %% ADR-018 §18.1: the Will is connection state, held in memory only
    %% (never persisted, never republished after a broker restart).
    D1a = D1#st{will = will_of(C)},
    %% S2.5: MQTT 5 separates "discard the old session now" (Clean
    %% Start) from "keep the new one after disconnect" (Session Expiry
    %% Interval). 3.1.1 ties both to clean_session.
    Persist = case C#connect.proto_level of
                  5 -> maps:get(session_expiry_interval, C#connect.props, 0) > 0;
                  _ -> not Clean
              end,
    %% session_present describes the session the client is about to get
    %% back, so it has to be read before the clean-session teardown.
    SP = session_present(Clean, C#connect.client_id),
    D2 = attach_session(C#connect.client_id, Clean, Persist, D1a),
    D3 = case Clean of
             true -> clean_session_teardown(D2);
             false -> restore_blob(D2)
         end,
    case subscribe_partitions(D3) of
        {ok, D4} ->
            D5 = count_connection(D4),
            %% MQ-17 #10: index this live session so a revocation can evict it.
            %% The immediate re-check closes the race between revoke/2's
            %% snapshot and this registration, and it is also the only
            %% revocation check the enhanced-auth path gets (it never runs
            %% authenticate/2).
            ok = broker_revocation:register_session(D5#st.principal, self()),
            case broker_security:revoked(D5#st.principal) of
                true ->
                    evict_self(D5);
                false ->
                    log(info, "session up: client_id=~p principal=~p "
                              "level=~p clean=~p session_present=~p "
                              "max_qos=~p keepalive_ms=~p",
                        [C#connect.client_id, D5#st.principal,
                         C#connect.proto_level, Clean, SP, D5#st.max_qos,
                         D5#st.keepalive_ms]),
                    %% E7/R7: the connect-time round is what serves a
                    %% reconnecting session its backlog and its DUP
                    %% resends -- leaving it to the poll tick would make
                    %% a catch-up arrive up to pull_poll_interval_ms late
                    %% even though we know, right here, that the session
                    %% may have unread state.
                    %%
                    %% ADR-012 §12.3 / ADR-018 §18.3 R3: a restored QoS 2
                    %% entry that had already been PUBREC'd resumes with
                    %% PUBREL and must NOT be re-PUBLISHed. Doing it before
                    %% the round also keeps the two from racing for the same
                    %% packet id.
                    schedule_round(resend_released(
                                     send_frame(connack_bin(SP, 0, D5), D5)))
            end;
        {error, Reason} ->
            {stop, {partition_subscribe_failed, Reason}, D3}
    end.

%% MQ-17 #10: evict this connection -- cancel any parked delayed Will, send a
%% DISCONNECT (0x87 Not authorized on v5; none on 3.1.1/3.1), clear the local
%% immediate Will and stop normal. This follows `event(#disconnect{}, ...)'s
%% "clean goodbye" semantics so terminate/3 does not publish the Will
%% (ADR-018 §18.1). Both the `mqtt_evict' message and the post-registration
%% re-check in connect_success/2 go through here.
evict_self(#st{client_id = ClientId, principal = Principal} = D) ->
    _ = mqtt_will_server:cancel(ClientId),
    _ = broker_revocation:unregister_session(Principal, self()),
    RC = case vsn(D) of 5 -> 16#87; _ -> 0 end,
    log(info, "evicted by revocation (client_id=~p principal=~p)",
        [ClientId, Principal]),
    {stop, normal, send_frame(enc(#disconnect{reason_code = RC}, D),
                              D#st{will = undefined})}.

%% S12-B (ADR-032 D7): ask the node-level gate and keep the lease in state.
%%
%% `{error, Code, D}' rather than a bare rejection, because the caller's refusal
%% path (`refuse/2') already knows how to frame a CONNACK for the negotiated
%% version. Code 3 is "Server unavailable" in 3.1.1 and maps to 0x89 "Server
%% busy" for v5 -- the closest thing v5 has to "this server is at capacity",
%% and the reason the gate must run *after* `proto_level' is in state.
admit(#st{admission = Lease} = D) when Lease =/= undefined ->
    %% A second CONNECT on a connection that already holds a slot must not take
    %% a second one: the protocol forbids it (the state machine will not route a
    %% CONNECT here again), but the guard makes the accounting local anyway.
    {ok, D};
admit(D) ->
    case broker_admission:try_acquire() of
        {rejected, Why} ->
            log(warning, "connection refused by admission gate: ~p", [Why]),
            {error, 3, D};
        Lease ->
            {ok, D#st{admission = Lease}}
    end.

%% ADR-018 §18.1: the CONNECT will fields, or `undefined' when there is no Will.
%% §3.1.3.2.2 keeps the Will Delay Interval with the will: it decides whether
%% publish_will/1 hands the message to `mqtt_will_server' instead of sending it
%% while the connection is dying.
will_of(#connect{will_flag = 0}) ->
    undefined;
will_of(#connect{will_topic = Topic, will_payload = Payload,
                 will_qos = QoS, will_retain = Retain, will_props = WProps}) ->
    Delay = case maps:get(will_delay_interval, WProps, 0) of
                D when is_integer(D), D >= 0 -> D;
                _ -> 0
            end,
    #{topic => Topic, payload => Payload, qos => QoS, retain => Retain,
      delay => Delay}.

%% ADR-012 §12.3: "already PUBREC'd, not yet PUBCOMP'd" resumes with PUBREL
%% alone. The restored entries were put in `released' by restore_blob/1.
resend_released(#st{released = Released} = D) ->
    lists:foldl(fun(Pid, DAcc) ->
                        send_frame(enc(#pubrel{packet_id = Pid}, DAcc), DAcc)
                end, D, lists:sort(maps:keys(Released))).

%% §4.3's stub, plus the E2 capability derivation: a backend whose capability
%% lacks fsync caps the session at QoS0 whatever the config claims, so a
%% contradictory `mqtt_max_qos = 1' on a memory backend is not honoured silently
%% (§3.3 freeze 3's early-failure half).
authenticate(#connect{keep_alive = KA, username = User, password = Pass}, D) ->
    MaxQos = effective_max_qos(opt(mqtt_max_qos, 1, D)),
    Principal = case {User, Pass} of
                    {undefined, undefined} ->
                        %% An anonymous CONNECT maps the client_id to itself as
                        %% principal (§4.3 freezes only the credentialed path;
                        %% registered as a deviation in design §13) -- unless the
                        %% deployment requires a credential. `mqtt' is in
                        %% `credential_capable/0', so a `{require_auth, [<<"mqtt">>]
                        %% must reject an anonymous CONNECT the same way it does
                        %% for WS/NATS/AMQP/Kafka/Pulsar. Refusing with the
                        %% same rc 4 as a wrong password keeps the "no
                        %% enumeration" invariant: an operator cannot turn
                        %% `require_auth' into a silent no-op by picking MQTT.
                        case broker_security:auth_required(<<"mqtt">>) of
                            true -> denied;
                            false -> D#st.client_id
                        end;
                    {U, P} ->
                        case broker_security:authenticate(U, P) of
                            {ok, Authenticated} -> Authenticated;
                            {error, _} -> denied
                        end
                end,
    case Principal of
        denied ->
            broker_metrics:inc(auth_failures),
            log(warning, "authentication failed for client_id=~p", [D#st.client_id]),
            %% §4.3's error must not distinguish "unknown user" from "wrong
            %% password"; 0x04 covers both.
            {error, 4, D};
        Pr ->
            %% MQ-17 #10: a revoked principal is refused the same way a wrong
            %% password is (rc 4 / v5 0x86), so the revocation state does not
            %% leak to the client.
            case broker_security:revoked(Pr) of
                true ->
                    broker_metrics:inc(auth_failures),
                    log(warning, "connect refused: principal revoked client_id=~p",
                        [D#st.client_id]),
                    {error, 4, D};
                false ->
                    case broker_security:authorize(Pr, {connect, D#st.client_id}) of
                        allow ->
                            {ok, D#st{max_qos = MaxQos,
                                      keepalive_ms = clamp_keepalive(KA, D),
                                      principal = Pr,
                                      tenant_id = broker_security:tenant_id(Pr)}};
                        deny ->
                            broker_metrics:inc(auth_failures),
                            log(warning, "connect not authorized for client_id=~p",
                                [D#st.client_id]),
                            {error, 5, D}
                    end
            end
    end.

%% MQTT 5 has 0x87 (not authorized); 3.1.1 only has 0x80.
suback_denied(D) ->
    case vsn(D) of
        5 -> 16#87;
        _ -> 128
    end.

%% S6 authorization hooks. The tenant is part of the request so
%% `broker_security' can distinguish "wrong tenant" from "wrong topic", and the
%% principal is `undefined' for an anonymous connection (which keeps the
%% pre-S6 allow-all posture unless an ACL rule names a principal).
acl_publish(Topic, D) ->
    broker_security:authorize(
      D#st.principal,
      #{action => publish, tenant_id => D#st.tenant_id,
        destination => Topic}).

acl_subscribe(Filter, D) ->
    broker_security:authorize(
      D#st.principal,
      #{action => subscribe, tenant_id => D#st.tenant_id,
        destination => Filter}).

effective_max_qos(ConfigMax) ->
    Ps = broker_queue:partition_ids(),
    Durable = lists:all(fun(P) ->
                               try broker_queue:capability(P) of
                                   Caps when is_list(Caps) ->
                                       lists:member(fsync, Caps);
                                   _ -> false
                               catch
                                   _:_ -> false
                               end
                        end, Ps),
    case Ps =/= [] andalso Durable of
        true -> ConfigMax;
        false -> min(ConfigMax, 0)
    end.

%% §4.5's non-zero keepalive is clamped to the server cap rather than disabled;
%% 0 takes the cap too (design §13 L3: an idle-forever session is not a thing in
%% S1).
clamp_keepalive(0, D) -> opt(max_keepalive_ms, 60000, D);
clamp_keepalive(Sec, D) when is_integer(Sec), Sec > 0 ->
    min(Sec * 1000, opt(max_keepalive_ms, 60000, D)).

session_present(false, ClientId) ->
    case broker_subscription:session(ClientId) of
        {ok, #{subs := [_ | _]} = Session} ->
            %% S2.5: a session whose Expiry Interval elapsed is not resumable
            %% even if nobody swept it yet.
            case session_expired(Session) of
                true -> 0;
                false -> 1
            end;
        _ -> 0
    end;
session_present(true, _ClientId) ->
    %% §4.2: a clean session is never a resumed one, even when leftover state
    %% from a previous non-clean session is about to be wiped.
    0.

session_expired(#{inflight := #{session_expires_at := At}}) when is_integer(At) ->
    At =< erlang:system_time(millisecond);
session_expired(_) ->
    false.

attach_session(ClientId, _Clean, Persist, D) ->
    %% attach/3 answers `{ok, PrevPid}' or raises: a worker that cannot answer is
    %% a dead gen_server call, not an `{error, _}' return, so there is no failure
    %% shape to handle here (dialyzer proved the old `error' clause unreachable).
    {ok, Prev} = broker_subscription:attach(ClientId, self(), Persist),
    %% Take the will_server generation for this ClientID *after* attach: if this
    %% is a takeover (a previous holder still has a dying Will parked) the bump
    %% invalidates it, so only a Will this connection later schedules can fire.
    %% Synchronous, so the next CONNECT cannot race the old connection's death.
    WillGen = try mqtt_will_server:adopt(ClientId) of
                  G when is_integer(G) -> G
              catch
                  _:_ -> 1
              end,
    case Prev of
        Pid when is_pid(Pid), Pid =/= self() ->
            Pid ! {mqtt_takeover, self()},
            log(info, "takeover of ~p from ~p", [ClientId, Pid]);
        _ ->
            %% undefined (no previous holder) or self (a reconnect that raced
            %% its own attach): nothing to hand the socket over to.
            ok
    end,
    maybe_monitor_owner(ClientId, D#st{attached = true, persist = Persist,
                                       will_gen = WillGen}).

%% Plan 2 §6: 开关关 → 不装 monitor（逐字节退化 I2）。开 → 记录本会话的分区与
%% owner，并 monitor owner 节点（owner 是本节点则不 monitor）。整段 try/catch
%% 兜底：broker_cluster 应用可能未加载（单机/未起集群），此时退化为「不装 monitor」。
maybe_monitor_owner(ClientId, D) ->
    case application:get_env(broker_cluster, session_replication, false) of
        true ->
            try
                Count = broker_cluster_session_owner:session_partition_count(),
                P = broker_cluster_session_owner:partition_of(ClientId, Count),
                Epoch = broker_cluster_session_owner:session_partition_epoch(),
                case broker_cluster_session_owner:session_owner(P) of
                    {ok, Owner} when is_atom(Owner), Owner =/= node() ->
                        _ = erlang:monitor_node(Owner, true),
                        D#st{owner_part = P, owner_node = Owner, owner_epoch = Epoch};
                    _ ->
                        D#st{owner_part = P, owner_node = undefined,
                             owner_epoch = Epoch}
                end
            catch _:_ -> D end;
        _ ->
            D
    end.

%% @doc Plan 3 (gap #3): 会话分区配置 epoch 变了就重算分区、重挂 monitor。
%% 连接/socket 完全不动（与缺口 #4 的零重连性质一致：这里不碰 socket）。
%% 旧分区上的陈旧写由既有 epoch fencing 拒绝（不变量 I6）。
remap_if_partition_moved(#st{owner_part = undefined} = D) ->
    D;
remap_if_partition_moved(#st{client_id = ClientId, owner_node = OldOwner,
                            owner_epoch = Seen} = D) ->
    try
        case broker_cluster_session_owner:session_partition_epoch() of
            Seen ->
                D;
            Epoch ->
                Count = broker_cluster_session_owner:session_partition_count(),
                NewP = broker_cluster_session_owner:partition_of(ClientId, Count),
                case OldOwner of
                    undefined -> ok;
                    _ -> _ = try erlang:monitor_node(OldOwner, false) catch _:_ -> ok end
                end,
                case broker_cluster_session_owner:session_owner(NewP) of
                    {ok, Owner} when is_atom(Owner), Owner =/= node() ->
                        _ = erlang:monitor_node(Owner, true),
                        D#st{owner_part = NewP, owner_node = Owner, owner_epoch = Epoch};
                    _ ->
                        %% C 已提交但新分区的 owner 尚未 assign（两条独立 ra 命令）：
                        %% 记 undefined 是安全的——投递走队列分区 pull 路径，不依赖
                        %% owner；下次 epoch 变化会重新读取 owner。
                        D#st{owner_part = NewP, owner_node = undefined,
                             owner_epoch = Epoch}
                end
        end
    catch _:_ -> D end.

%% @doc 诊断/测试用：读一条连接当前记录的会话分区。纯读，不改状态。
%%
%% 注意：内部用 `sys:get_state/1'，**同步阻塞目标 gen_statem 进程**。仅限
%% 测试/排障使用，绝不可出现在任何生产/热路径调用链上。
-spec owner_part(pid()) -> non_neg_integer() | undefined.
owner_part(Pid) ->
    case sys:get_state(Pid) of
        {_StateName, #st{owner_part = P}} -> P;
        _ -> undefined
    end.

%% @doc 纯判定：owner 死亡事件是否属于本连接、且可发起 claim。本 conn_fsm 一个连接
%% 只持一个会话（一个 owner_part/owner_node），故只需比对记录的 owner 与死亡节点。
%% 与 nodedown 子句的 guard `#st{owner_node = Node}' 同义，提到 body 里作为可单测的
%% 显式意图断言（`true = takeover_target(D#st.owner_node, Node)'）。
-spec takeover_target(node() | undefined, node()) -> boolean().
takeover_target(OwnerNode, NodedownNode) ->
    OwnerNode =/= undefined andalso OwnerNode =:= NodedownNode.

clean_session_teardown(D) ->
    %% ADR-019 §19.2: an exclusive subscription is *removed*, a group membership
    %% is only *left* -- the group outlives any one consumer, and the last one to
    %% leave deletes the SubRef itself.
    lists:foreach(
      fun(#{kind := exclusive, filter := Filter}) ->
              _ = broker_subscription:unsubscribe(D#st.client_id, Filter);
         (#{sub_ref := Ref}) ->
              _ = broker_subscription:leave(Ref, D#st.client_id)
      end, broker_subscription:subscriptions(D#st.client_id)),
    %% Clearing the blob here is what makes the boot residue (an empty `.subs'
    %% with no `.inflight') harmless, and is the §4.2 "start from zero".
    _ = try broker_subscription:inflight(D#st.client_id, undefined) catch _:_ -> ok end,
    D#st{pending = #{}, pending_qos = #{}, released = #{}, received = #{},
         retained_queue = [], pending_rev = #{}, sent = #{}, sent_at = #{},
         retry_reported = #{}, next_pid = 1, inflight_dirty = false}.

%% The blob is `vsn 3' (ADR-018 §18.3 R3; S2.5 added the §3.8.4 subscription
%% state). A `vsn 1' blob from S1 is read as "pending, all QoS 1, no release
%% state" -- semantically identical to S1's world, so the upgrade is safe in one
%% direction only (D9). A `vsn 2' blob restores without the subscription map.
restore_blob(#st{client_id = ClientId} = D) ->
    case broker_subscription:session(ClientId) of
        {ok, #{inflight := #{pending := PList} = Blob}}
          when is_list(PList) ->
            Pending = maps:from_list(PList),
            case maps:get(vsn, Blob, 1) of
                1 ->
                    restore_with(Pending, maps:map(fun(_, _) -> 1 end, Pending),
                                 #{}, #{}, Blob, D);
                _ ->
                    restore_with(Pending,
                                 maps:get(qos, Blob, #{Pid => 1 || {Pid, _} <- PList}),
                                 maps:get(released, Blob, #{}),
                                 maps:get(received, Blob, #{}),
                                 Blob, D)
            end;
        _ ->
            D
    end.

restore_with(Pending, Qos, Released, Received, Blob, D) ->
    %% `sent' stays empty on purpose: the blob is the PREVIOUS connection's
    %% in-flight set, and everything in it is owed exactly one DUP=1 resend by
    %% this one (R7, §4.1). Entries in `released' get PUBREL instead.
    %%
    %% The pattern already destructures `{Refs, {P, O}}', so every restored entry
    %% is positional by construction -- blob/1 filtered the retained replays out
    %% before writing. No second predicate is needed (and one would be dead code).
    Rev = maps:from_list([{Pos, Pid} || {Pid, {_Refs, Pos}} <- maps:to_list(Pending)]),
    %% vsn 3 added the §3.8.4 subscription state; earlier blobs simply keep the
    %% connection default (no ids, no No Local / RAP flags).
    Subs = case maps:get(vsn, Blob, 1) of
               V when V >= 3 -> maps:get(subs, Blob, []);
               _ -> []
           end,
    SubIds = maps:from_list([{F, Id} || {F, Id, _NL, _Rap} <- Subs]),
    SubFlags = maps:from_list([{F, {NL, Rap}} || {F, _Id, NL, Rap} <- Subs]),
    %% Topic Alias maps are deliberately NOT restored: §3.3.2.3.4 MQTT-3.3.2-7
    %% forbids carrying alias mappings across Network Connections, so a reconnect
    %% -- even a clean=0 one that restores the rest of the session -- is a fresh
    %% start for `alias_in' and `alias_out' (empty maps, cursor 1, the record
    %% defaults). This is why blob/1 needs no alias key and why the blob version
    %% stays at 3.
    D#st{next_pid = maps:get(next_pid, Blob, 1),
         pending = Pending,
         pending_qos = Qos,
         released = maps:filter(fun(Pid, _) -> maps:is_key(Pid, Pending) end,
                                Released),
         received = Received,
         pending_rev = Rev,
         sub_ids = SubIds,
         sub_flags = SubFlags,
         alias_in = #{},
         alias_out = #{},
         next_alias_out = 1}.

%% The partition notifications this conn needs to wake on (design §5.2). The
%% subscription set belongs to the queue worker, which monitors us, so an
%% abnormal death is cleaned up there as well (unsubscribe/2 stays for the
%% races §5.2 note 3 describes).
subscribe_partitions(D) ->
    Ps = broker_queue:partition_ids(),
    Results = [{P, try broker_queue:subscribe(P, self()) catch _:_ -> ok end}
               || P <- Ps],
    case Ps =/= [] andalso length([ok || {_, ok} <- Results]) =:= length(Ps) of
        true -> {ok, D#st{partitions = Ps}};
        false -> {error, {partial, Results}}
    end.

%%%_* PUBLISH inbound ---------------------------------------------------------

handle_publish(#publish{qos = QoS, topic = Topic, packet_id = WirePid,
                        payload = Payload, retain = Retain, props = Props},
               #st{proto_level = 5} = D) ->
    %% v5-only input validation + Topic Alias resolution (§3.3.2.3.4) before
    %% anything is stored:
    %%   * a PUBLISH from the client carries no Subscription Identifier -- that
    %%     property is server-to-client only (0x82).
    %%   * Topic Alias: 0 is never a valid alias (MQTT-3.3.2-8) and a Client MUST
    %%     NOT send one above the Topic Alias Maximum the server announced in its
    %%     own CONNACK (MQTT-3.3.2-9) -- either is 0x94 Topic Alias invalid.
    %%     With `topic_alias_max = 0' the feature is off, so any alias is 0x94
    %%     (zero regression for clients that never send one).
    %%   * an empty topic name must resolve through a mapping the client itself
    %%     registered earlier on THIS connection (§3.3.2.3.4 MQTT-3.3.2-7 forbids
    %%     carrying mappings across Network Connections); an empty topic with no
    %%     alias is 0x91 Packet payload invalid (§3.3.2.2).
    %% The resolved real topic goes downstream; the alias itself never rides the
    %% #broker_message.
    Idx = maps:is_key(subscription_identifier, Props),
    Alias = maps:get(topic_alias, Props, undefined),
    Max = D#st.topic_alias_max,
    if
        Idx ->
            protocol_error(16#82, "subscription_identifier in a client PUBLISH", D);
        Alias =/= undefined, not (Alias >= 1 andalso Alias =< Max) ->
            %% MQTT-3.3.2-8/9: 0, or beyond what we announced -- the client's fault.
            protocol_error(16#94, "topic_alias not in 1..topic_alias_maximum",
                           D);
        Alias =/= undefined, byte_size(Topic) =:= 0 ->
            case maps:find(Alias, D#st.alias_in) of
                {ok, RealTopic} ->
                    handle_publish_in(QoS, RealTopic, WirePid, Payload, Retain,
                                      maps:remove(topic_alias, Props), D);
                error ->
                    %% The value is in range but never mapped (a real client only
                    %% sends an empty topic after registering it, so this peer
                    %% is broken); §3.3.2.3.4 leaves it to the receiver.
                    protocol_error(16#94, "topic_alias not mapped on this connection",
                                   D)
            end;
        Alias =/= undefined ->
            %% Non-empty topic + alias: register/overwrite the mapping, dispatch
            %% on the real topic (§3.3.2.3.4).
            D1 = D#st{alias_in = maps:put(Alias, Topic, D#st.alias_in)},
            handle_publish_in(QoS, Topic, WirePid, Payload, Retain,
                              maps:remove(topic_alias, Props), D1);
        byte_size(Topic) =:= 0 ->
            protocol_error(16#91, "empty topic without a topic alias", D);
        true ->
            handle_publish_in(QoS, Topic, WirePid, Payload, Retain, Props, D)
    end;
handle_publish(#publish{qos = QoS, topic = Topic, packet_id = WirePid,
                        payload = Payload, retain = Retain, props = Props}, D) ->
    handle_publish_in(QoS, Topic, WirePid, Payload, Retain, Props, D).

handle_publish_in(QoS, Topic, WirePid, Payload, Retain, Props, D) ->
    broker_metrics:inc(publish_total),
    %% S2-G (design §4.7): MQTT 3.1.1 has no quota frame, so an overloaded
    %% producer is told by a disconnect before the PUBACK -- never by an ack for
    %% a record the broker refused to take.
    case mqtt_backpressure:producer(mailbox_len(),
                                    opt(publish_mailbox_limit, 1000, D)) of
        ok ->
            handle_publish0(QoS, Topic, WirePid, Payload, Retain, Props, D);
        {reject, mailbox} ->
            broker_metrics:inc(backpressure_disconnects),
            log(warning, "publish refused: mailbox over the limit (topic=~p)",
                [Topic]),
            {stop, {backpressure, mailbox}, D}
    end.

handle_publish0(QoS, Topic, WirePid, Payload, Retain, Props, D) ->
    %% ADR-018 §18.3 R5: a repeated QoS 2 PUBLISH (same packet id, same
    %% connection) is answered with PUBREC and never dispatched twice. This
    %% check runs before any storage work so the dedupe costs nothing.
    case QoS =:= 2 andalso maps:is_key(WirePid, D#st.received) of
        true ->
            log(info, "qos2 duplicate publish pid=~p, re-PUBREC", [WirePid]),
            {state, connected, send_frame(
                                enc(#pubrec{packet_id = WirePid}, D), D)};
        false ->
            handle_publish1(Topic, Payload, QoS, WirePid, Retain, Props, D)
    end.

handle_publish1(Topic, Payload, QoS, WirePid, Retain, Props, D) ->
    case acl_publish(Topic, D) of
        deny ->
            broker_metrics:inc(authz_failures),
            log(warning, "publish not authorized topic=~p", [Topic]),
            %% Same shape as an event-policy rejection: a v5 client gets an
            %% explicit reason code, a 3.1.1 client sees a disconnect and will
            %% not retry a permanent authorization failure forever.
            case {vsn(D), QoS} of
                {5, 1} ->
                    {state, connected,
                     send_frame(enc(#puback{packet_id = WirePid,
                                            reason_code = 16#87}, D), D)};
                {5, 2} ->
                    {state, connected,
                     send_frame(enc(#pubrec{packet_id = WirePid,
                                            reason_code = 16#87}, D), D)};
                _ ->
                    {stop, normal, D}
            end;
        allow ->
            handle_publish_allowed(Topic, Payload, QoS, WirePid, Retain,
                                   Props, D)
    end.

handle_publish_allowed(Topic, Payload, QoS, WirePid, Retain, Props, D) ->
    try
        {ok, Env} = broker_router:env(),
        %% route/3 is the ONLY partition oracle (ADR-010): even with no
        %% subscriber indexed it answers `{ok, [{Partition, []}]}' -- the hash of
        %% the destination, not a guess. The Ctx is the ADR-009 publisher view;
        %% S1's hash router does not consult it, but the frozen contract says
        %% the caller supplies one, and a real one costs nothing.
        Ctx = #route_ctx{tenant_id = D#st.tenant_id,
                         publisher = D#st.principal,
                         reliability = reliability_of(QoS)},
        {ok, Routed} = broker_router_hash:route(Topic, Ctx, Env),
        %% The list always names at least the destination's own partition: ADR-010
        %% makes the hash the answer, so "nothing is subscribed" is `{ok, [{P, []}]}',
        %% never `[]'. A router that ever returns the empty list is a contract break
        %% and the surrounding try reports it as ours, not as a silently invented
        %% partition 0.
        [{Partition, Refs} | _] = Routed,
        Msg0 = build_message(Topic, Payload, QoS, WirePid, Partition, Retain,
                             Props, D),
        MsgA = annotate_epoch(Msg0),
        %% S3 (ADR-020): the policy seam runs before any storage work. A
        %% rejection never reaches the log; an accepted event carries its
        %% decoded view in `event'. The default `pass_through' is the identity,
        %% so 3.1.1 bytes and S2 metadata are unchanged.
        case broker_event:apply_policy(MsgA) of
            {ok, Msg} ->
                case broker_event:duplicate(Msg) of
                    false ->
                        store_and_ack(Msg, QoS, Partition, Refs, WirePid,
                                      Retain, D);
                    true ->
                        %% Duplicate inside a configured window: ACK the
                        %% publisher (it did its job) but do not store a second
                        %% copy. QoS2 still completes the handshake.
                        duplicate_publish(Msg, QoS, WirePid, D)
                end;
            {error, EventReason} ->
                %% Reject: no ACK for the record. The optional isolation copy
                %% is best-effort evidence, never a promotion to accepted; it
                %% is written inside `broker_event:apply_policy/1' now (the
                %% shared publish-path seam), so it is not repeated here.
                reject_event(QoS, WirePid, EventReason, D)
        end
    catch
        Class:CatchReason:Stack ->
            log(warning, "publish path failed ~p:~p ~p",
                [Class, CatchReason, Stack]),
            {stop, {publish_failed, CatchReason}, D}
    end.

%% A duplicate event was already stored: acknowledge without a second append.
duplicate_publish(_Msg, 0, _WirePid, D) ->
    {state, connected, D};
duplicate_publish(_Msg, 1, WirePid, D) ->
    {state, connected, send_frame(enc(#puback{packet_id = WirePid}, D), D)};
duplicate_publish(_Msg, 2, WirePid, D) ->
    %% PUBREC starts the release phase; the following PUBREL hits the existing
    %% "unknown pubrel gets PUBCOMP" path, so the client sees a clean handshake.
    {state, connected, send_frame(enc(#pubrec{packet_id = WirePid}, D), D)}.

%% MQTT 5 can say "not accepted" in the ack itself; 3.1.1 cannot, so the only
%% honest signal is to close without acking (the QoS1/2 publisher retries).
reject_event(QoS, WirePid, Reason, D) ->
    log(warning, "publish rejected by event policy: ~p (qos=~p)",
        [Reason, QoS]),
    case {vsn(D), QoS} of
        {5, 1} ->
            {state, connected,
             send_frame(enc(#puback{packet_id = WirePid,
                                    reason_code = 16#83}, D), D)};
        {5, 2} ->
            {state, connected,
             send_frame(enc(#pubrec{packet_id = WirePid,
                                    reason_code = 16#83}, D), D)};
        _ ->
            %% 3.1.1 has no refusal frame. Closing is the only honest signal:
            %% the QoS1/2 publisher retries, and a Will (if any) still fires.
            {stop, normal, D}
    end.

store_and_ack(Msg, 0, _Partition, Refs, _WirePid, Retain, D) ->
    %% §4.4: QoS0 does not enter the log. It reaches subscribers through the
    %% unpositioned push, and no cursor is involved (the pull loop's read-and-
    %% skip only ever sees stored traffic). ADR-018 §18.2: the retain tree is
    %% updated first, in async mode -- QoS0 has no durability promise, so the
    %% ack window is irrelevant here.
    D1 = retain_update(Msg, Retain, async, D),
    _ = try
        broker_subscription:dispatch(Refs, {undefined, undefined, Msg})
    catch
        _:_ -> ok
    end,
    {state, connected, D1};
store_and_ack(Msg, QoS, Partition, Refs, WirePid, Retain, D)
  when QoS =:= 1; QoS =:= 2 ->
    T0 = erlang:monotonic_time(microsecond),
    try broker_queue:append(Partition, Msg, fsync) of
        {ok, Offset} ->
            broker_metrics:observe(
              publish_latency_us,
              erlang:monotonic_time(microsecond) - T0),
            %% ADR-018 §18.2 order: append(fsync) -> retain store(fsync) -> ACK
            %% -> dispatch. A failed retain store withholds the ACK (the
            %% publish's durability promise covers the retained state too) but
            %% the WAL record stays: a duplicate after reconnect is allowed,
            %% a lost retained value is not.
            case retain_store(Msg, Retain, sync) of
                ok ->
                    ack_and_dispatch(Msg, QoS, Partition, Offset, Refs,
                                     WirePid, D);
                {error, Reason} ->
                    log(warning, "retain store failed ~p, dropping connection",
                        [Reason]),
                    {stop, {retain_store_failed, Reason}, D}
            end;
        Other ->
            %% The ack IS the contract: no PUBACK on failure, and the publish
            %% retry semantics belong to the caller (J7). An `overloaded' answer
            %% is S2-G's bounded-writer refusal: the record was not written, so
            %% the disconnect is the honest signal and the client's retry owns
            %% the rest.
            case Other of
                {error, {overloaded, _}} ->
                    broker_metrics:inc(backpressure_disconnects);
                _ ->
                    ok
            end,
            log(warning, "append failed ~p, dropping connection", [Other]),
            {stop, {append_failed, Other}, D}
    catch
        Class:Reason ->
            %% A crashing append is the same honest disconnect as a returned
            %% error: the record's durability was never confirmed.
            broker_metrics:inc(backpressure_disconnects),
            log(warning, "append crashed ~p:~p, dropping connection",
                [Class, Reason]),
            {stop, {append_failed, {Class, Reason}}, D}
    end.

%% (e) The ack goes out the moment fsync returned (ADR-007/R1a). The packet id
%% echoes the client's own (§2.4: an ack carries the id of the PUBLISH it
%% answers), so it never enters this conn's outbound id space -- `pending' is
%% keyed by take_pid numbers alone.
ack_and_dispatch(Msg, 1, Partition, Offset, Refs, WirePid, D) ->
    %% S2.5: 0x10 (No matching subscribers) is the honest v5 answer when the
    %% routed set is empty; 3.1.1 keeps the same two-byte PUBACK it always had.
    RC = case Refs of [] -> 16#10; _ -> 0 end,
    D1 = send_frame(enc(#puback{packet_id = WirePid, reason_code = RC}, D), D),
    %% Delivery failure must not be silent: the publisher got a PUBACK (success)
    %% but subscribers will never see this message. Log at error level so the
    %% gap is observable in the broker logs, not hidden in a catch-all.
    try broker_subscription:dispatch(Refs, {Partition, Offset, Msg})
    catch Class:Reason ->
        logger:error("MQTT dispatch failed for client ~p partition ~p offset ~p: "
                     "~p:~p (publisher got PUBACK, delivery lost)",
                     [D#st.client_id, Partition, Offset, Class, Reason])
    end,
    {state, connected, D1};
ack_and_dispatch(Msg, 2, Partition, Offset, Refs, WirePid, D0) ->
    %% ADR-018 §18.3 R5 (Method A): the message is delivered on PUBLISH, and
    %% `received' only remembers the id so a repeat is not delivered twice.
    %% R4: the cap is checked BEFORE the state grows; over the cap is a
    %% deliberate disconnect, never a silent drop of the record.
    case remember_received(WirePid, D0) of
        {ok, D1} ->
            D2 = send_frame(enc(#pubrec{packet_id = WirePid}, D1), D1),
            _ = try
                broker_subscription:dispatch(Refs, {Partition, Offset, Msg})
            catch
                _:_ -> ok
            end,
            {state, connected, D2};
        {overflow, D1} ->
            {stop, qos2_state_overflow, D1}
    end.

%% The retain tree holds the message itself. `retain_store/3' is the checked,
%% fsync'd path (QoS > 0) and `retain_update/4' the fire-and-forget one (QoS 0).
%%
%% Three shapes, per §3.3.1.3 / ADR-018 §18.2:
%%   * retain = 0     -> the tree is not touched at all (a normal publish).
%%   * retain = 1, payload = <<>> -> DELETE the topic's entry; the empty message
%%     still reaches live subscribers through dispatch.
%%   * retain = 1, payload non-empty -> overwrite the topic's entry.
retain_store(_Msg, 0, _Mode) ->
    ok;
retain_store(#broker_message{payload = <<>>} = Msg, 1, Mode) ->
    case broker_retain:delete(Msg#broker_message.destination, Mode) of
        ok -> ok;
        {error, _} = Err -> Err
    end;
retain_store(Msg, 1, Mode) ->
    case broker_retain:put(Msg, Mode) of
        ok -> ok;
        %% Bounded refusal (ADR-018 §18.2): the message still goes out to live
        %% subscribers and is still acked; only the retained state is skipped.
        {error, overflow} -> ok;
        {error, _} = Err -> Err
    end.

retain_update(Msg, Retain, Mode, D) ->
    _ = retain_store(Msg, Retain, Mode),
    D.

remember_received(Pid, #st{received = R} = D) ->
    Cap = opt(max_qos2_state_per_session, 100, D),
    case maps:size(R) + maps:size(D#st.released) >= Cap of
        true ->
            broker_metrics:inc(qos2_state_overflow),
            log(warning, "mqtt_qos2_state_overflow (received=~p released=~p cap=~p)",
                [maps:size(R), maps:size(D#st.released), Cap]),
            {overflow, D};
        false ->
            {ok, D#st{received = R#{Pid => true}, inflight_dirty = true}}
    end.

reliability_of(0) -> os_buffer;
reliability_of(_) ->
    %% ADR-021 §D5: `replicated_commit' is only advertised when the cluster app
    %% installed a replicator; otherwise this is the frozen S1~S3 `fsync'.
    broker_queue:reliability().

build_message(Topic, Payload, QoS, WirePid, Partition, Retain, Props, D) ->
    Created = erlang:system_time(millisecond),
    {TraceHeaders, Props1} = take_trace_properties(Props),
    #broker_message{
      message_id = crypto:strong_rand_bytes(16),
      tenant_id = D#st.tenant_id,
      destination = Topic,
      partition_id = Partition,
      payload = Payload,
      payload_encoding = raw,
      headers = TraceHeaders,
      proto_meta = maps:merge(#{qos => QoS, dup => 0, retain => Retain,
                                packet_id => WirePid,
                                %% §3.8.3.1 No Local: the delivering conn needs
                                %% to know which connection published a message.
                                client_id => D#st.client_id},
                              mqtt_meta(Props1)),
      persistence = case QoS of 0 -> transient; _ -> durable end,
      reliability = reliability_of(QoS),
      created_at = Created,
      expires_at = expiry(Created, Props, D),
      event = undefined}.

%% ADR-021 §D3: carry the epoch the publisher saw into `proto_meta' so the
%% queue's fencing guard can reject a write stamped by an owner that has since
%% been replaced. This is a `persistent_term' lookup, not a call into
%% `broker_cluster': a single node without the cluster app pays nothing and
%% keeps the exact S1~S3 metadata shape.
annotate_epoch(Msg) ->
    case persistent_term:get({broker_cluster, epoch}, undefined) of
        EpochOf when is_function(EpochOf, 1) ->
            case EpochOf(Msg#broker_message.partition_id) of
                {ok, Epoch} ->
                    Meta = Msg#broker_message.proto_meta,
                    Msg#broker_message{proto_meta = Meta#{cluster_epoch => Epoch}};
                _ ->
                    Msg
            end;
        _ ->
            Msg
    end.

%% S2.5 (ADR-017 §17.2): MQTT 5 PUBLISH properties land in `proto_meta', never
%% in `headers'. Only keys that were actually on the wire are added, so a 3.1.1
%% publish keeps the exact S2 metadata shape.
mqtt_meta(Props) ->
    lists:foldl(fun({Prop, Key}, Acc) ->
                        case maps:find(Prop, Props) of
                            {ok, V} -> Acc#{Key => V};
                            error -> Acc
                        end
                end, #{},
                [{user_properties, mqtt_user_properties},
                 {payload_format_indicator, mqtt_payload_format},
                 {content_type, mqtt_content_type},
                 {response_topic, mqtt_response_topic},
                 {correlation_data, mqtt_correlation_data}]).

%% README §10.2 / ADR-017 §17.2: MQTT 5 PUBLISH properties live in
%% `proto_meta', not `headers'.  Lift the two W3C trace keys into `headers'
%% so the shared `broker_event:apply_policy/2' seam validates and gates them
%% exactly as it does for the five header-channel protocols, and strip them
%% from the property list so an opted-out deployment cannot leak the raw
%% client value through the unchanged property round-trip.  3.1.1 has no
%% properties, so this is a no-op there.
take_trace_properties(Props) when is_map(Props) ->
    case maps:get(user_properties, Props, []) of
        Pairs when is_list(Pairs) ->
            Trace = trace_pairs(Pairs),
            Rest = [{K, V} || {K, V} <- Pairs, not is_trace_key(K)],
            Props1 = case Rest of
                         [] -> maps:remove(user_properties, Props);
                         _ -> Props#{user_properties => Rest}
                     end,
            {Trace, Props1};
        _ ->
            {#{}, Props}
    end.

trace_pairs(Pairs) ->
    lists:foldl(
      fun({K, V}, Acc) ->
              %% First occurrence wins; W3C forbids duplicate members, so a
              %% second `traceparent' is dropped rather than forwarded.
              case is_trace_key(K) andalso not maps:is_key(K, Acc) of
                  true -> Acc#{K => V};
                  false -> Acc
              end;
         (_, Acc) ->
              Acc
      end, #{}, Pairs).

is_trace_key(<<"traceparent">>) -> true;
is_trace_key(<<"tracestate">>) -> true;
is_trace_key(_) -> false.

%% TTL (ADR-015 §15.4): `expires_at' is the absolute ms deadline the publisher
%% path computed from `message_ttl_ms'. `undefined' never expires -- that is the
%% S1/S2-A default and the E-12 assertion.
expired(#broker_message{expires_at = undefined}) ->
    false;
expired(#broker_message{expires_at = At}) when is_integer(At) ->
    At =< erlang:system_time(millisecond).

%% S2.5: a v5 Message Expiry Interval is a second deadline on the same slot.
%% Both bounds are absolute, so the effective lifetime is the smaller one; an
%% absent bound is `undefined'.
expiry(Created, Props, D) ->
    Config = case opt(message_ttl_ms, 0, D) of
                 TTL when is_integer(TTL), TTL > 0 -> Created + TTL;
                 _ -> undefined
             end,
    case maps:get(message_expiry_interval, Props, undefined) of
        Interval when is_integer(Interval), Interval >= 0 ->
            min_bound(Config, Created + Interval * 1000);
        _ ->
            Config
    end.

min_bound(undefined, B) -> B;
min_bound(A, B) -> min(A, B).

%%%_* Ack timeout -> worker retry (S2-E E-1) ----------------------------------

%% MQTT 3.1.1 has no nack, so "the peer did not finish this delivery" is only
%% observable as elapsed time. The connection detects it -- it already holds
%% `sent_at' for every wire attempt -- and reports it once per attempt; the
%% worker owns the backoff clock and the attempt budget (ADR-015 §15.1).
report_ack_timeouts(D) ->
    TimeoutUs = opt(ack_timeout_ms, 30000, D) * 1000,
    Now = erlang:monotonic_time(microsecond),
    maps:fold(
      fun(Pid, SentAt, DAcc) ->
              case is_integer(SentAt) andalso Now - SentAt >= TimeoutUs
                  andalso not maps:is_key(Pid, DAcc#st.retry_reported) of
                  true -> report_timeout(Pid, DAcc);
                  false -> DAcc
              end
      end, D, D#st.sent_at).

report_timeout(Pid, D) ->
    case maps:get(Pid, D#st.pending, undefined) of
        {Refs, {P, O}} when is_integer(P), is_integer(O) ->
            ClientId = D#st.client_id,
            lists:foreach(fun(Ref) ->
                                  _ = try
                                      broker_subscription:retry(Ref, P, O,
                                      ClientId)
                                  catch
                                      _:_ -> ok
                                  end
                          end, Refs),
            case all_shared(Refs) of
                true ->
                    %% A shared offset is re-claimed, never resent: the worker
                    %% released it back to the pool, so this in-flight entry is
                    %% stale. Dropping it makes the next claim a fresh delivery
                    %% (new packet id) instead of a silent duplicate.
                    drop_local(Pid, {P, O}, D);
                false ->
                    D#st{retry_reported = (D#st.retry_reported)#{Pid => true}}
            end;
        _ ->
            D
    end.

all_shared([]) ->
    false;
all_shared(Refs) ->
    lists:all(fun(Ref) -> element(1, Ref) =:= shared end, Refs).

drop_local(Pid, Pos, D) ->
    D#st{pending = maps:remove(Pid, D#st.pending),
         pending_qos = maps:remove(Pid, D#st.pending_qos),
         released = maps:remove(Pid, D#st.released),
         pending_rev = remove_rev(D#st.pending_rev, Pos, Pid),
         sent = maps:remove(Pid, D#st.sent),
         sent_at = maps:remove(Pid, D#st.sent_at),
         retry_reported = maps:remove(Pid, D#st.retry_reported),
         inflight_dirty = true}.

%% A redelivery wake from the worker. The offset is still the sub's read
%% position (the cursor only moves on ack), so the same packet id is reused with
%% DUP=1 (R7). Several subscriptions can name the same {P, O}; the first wake
%% refreshes `sent_at', which makes the others no-ops -- one timeout must not
%% become N duplicates.
redeliver(SubRef, P, O, D) ->
    case broker_subscription:role(SubRef, D#st.client_id) of
        active ->
            case maps:get({P, O}, D#st.pending_rev, undefined) of
                Pid when is_integer(Pid) ->
                    redeliver_pid(Pid, P, O, D);
                undefined ->
                    %% Nothing in flight here: the ordinary round re-reads from
                    %% the cursor (which is still at O).
                    wake(connected, D)
            end;
        _ ->
            {state, connected, D}
    end.

redeliver_pid(Pid, P, O, D) ->
    case overdue(Pid, D) of
        false ->
            %% Another subscription's wake (or a poll tick) already resent it.
            {state, connected, D};
        true ->
            case maps:is_key(Pid, D#st.released) of
                true ->
                    {D1, _} = resend(Pid, P, O, undefined, D),
                    {state, connected, clear_reported(Pid, D1)};
                false ->
                    case read_one(P, O) of
                        {ok, Msg} ->
                            case expired(Msg) of
                                true -> expire_local(Pid, P, O, D);
                                false ->
                                    {D1, _} = resend(Pid, P, O, Msg, D),
                                    {state, connected, clear_reported(Pid, D1)}
                            end;
                        error ->
                            {state, connected, D}
                    end
            end
    end.

overdue(Pid, D) ->
    TimeoutUs = opt(ack_timeout_ms, 30000, D) * 1000,
    Now = erlang:monotonic_time(microsecond),
    case maps:get(Pid, D#st.sent_at, undefined) of
        undefined -> true;
        SentAt -> Now - SentAt >= TimeoutUs
    end.

clear_reported(Pid, D) ->
    D#st{retry_reported = maps:remove(Pid, D#st.retry_reported)}.

read_one(P, O) ->
    try broker_queue:read_from(P, O, 1) of
        {ok, [{O, Msg}], _Next} -> {ok, Msg};
        _ -> error
    catch
        Class:Reason -> {error, {read_crashed, {Class, Reason}}}
    end.

%% The message expired while it sat in flight: the retry is over, the cursor
%% moves, and no further wake will name this offset.
expire_local(Pid, P, O, D) ->
    {Refs, Pos} = maps:get(Pid, D#st.pending),
    D1 = release_pid(Pid, Pos, D),
    lists:foreach(fun(Ref) -> ack_skip(Ref, P, O, D1#st.client_id) end, Refs),
    broker_metrics:inc(ttl_expired_total),
    after_release(D1).

%%%_* SUBSCRIBE / UNSUBSCRIBE -------------------------------------------------

%% 3.1.1 entries carry only `{Filter, QoS}'; v5 carries the §3.8.3.1 options.
%% Everything downstream works on the 5-tuple so the options are never lost.
handle_subscribe(#subscribe{packet_id = Pid, topics = Topics0,
                            props = Props}, D) ->
    Topics = [norm_sub_opts(T) || T <- Topics0],
    %% §3.8.3 (MQTT-3.8.3-3/4): exactly one positive Subscription Identifier
    %% (repeated properties decode to a list), and No Local on a Shared
    %% Subscription is a protocol error. Both disconnect.
    case {sub_id_ok(Props),
          [Filter || {Filter, _, NL, _, _} <- Topics,
                     NL =:= 1, shared_filter(Filter) =/= none]} of
        {ok, []} ->
            handle_subscribe1(Pid, Topics, Props, D);
        {error, _} ->
            log(warning, "bad subscription_identifier on SUBSCRIBE", []),
            protocol_error(16#82, "invalid subscription_identifier", D);
        {ok, _} ->
            log(warning, "no_local on a shared subscription", []),
            protocol_error(16#82, "no_local on a shared subscription", D)
    end.

sub_id_ok(Props) ->
    case maps:get(subscription_identifier, Props, undefined) of
        undefined -> ok;
        I when is_integer(I), I > 0, I =< 268435455 -> ok;
        _ -> error
    end.

handle_subscribe1(Pid, Topics, Props, D0) ->
    %% RH=1 (§3.8.3.1): "send retained messages if there is no other
    %% subscription with the same topic filter" -- read BEFORE this SUBSCRIBE
    %% merges its own entries into the maps. The session's filters live in
    %% both maps (an id is only stored when the client supplied one), so the
    %% key sets union into the real subscription set.
    Existing = maps:from_keys(
                 maps:keys(D0#st.sub_ids) ++ maps:keys(D0#st.sub_flags), ok),
    Pairs = [begin {Code, Ref} = grant(Filter, ReqQoS, D0),
                   {{Filter, ReqQoS, NL, Rap, RH}, Code, Ref}
             end || {Filter, ReqQoS, NL, Rap, RH} <- Topics],
    Codes = [Code || {_, Code, _} <- Pairs],
    %% A granted code is exactly 0, 1 or 2; 128 and 16#87 are refusals.
    Granted = [{Filter, Code, NL, Rap, RH}
               || {{Filter, _, NL, Rap, RH}, Code, _} <- Pairs,
                  is_integer(Code), Code =< 2],
    NewRefs = [{Ref, real_filter(Filter)}
               || {{Filter, _, _, _, _}, Code, Ref} <- Pairs,
                  is_integer(Code), Code =< 2, Ref =/= undefined],
    D1 = send_frame(suback_bin(Pid, Codes, D0), D0),
    %% S2.5: a Subscription Identifier rides on every outbound PUBLISH that a
    %% matching subscription caused; it never enters the message metadata. A
    %% refused (0x80) entry has no subscription, so it stores neither the id
    %% nor the §3.8.3.1 flags.
    D2 = remember_sub_ids(Granted, Props, D1),
    D3 = remember_sub_flags(Granted, D2),
    D4 = D3#st{sub_refs = lists:foldl(fun({Ref, F}, Acc) ->
                                              Acc#{Ref => F}
                                      end, D3#st.sub_refs, NewRefs)},
    %% ADR-018 §18.2: the replay comes AFTER the SUBACK (the client must know
    %% its filter was granted before retained traffic arrives) and is queued
    %% rather than sent inline, because it shares the `max_inflight' window
    %% with ordinary delivery.
    drain_retained(enqueue_retained(Granted, Existing, D4)).

norm_sub_opts({Filter, QoS}) ->
    {Filter, QoS, 0, 0, 0};
norm_sub_opts({Filter, QoS, NL, Rap, RH}) ->
    {Filter, QoS, NL, Rap, RH}.

%% Keep a Subscription Identifier and the No Local / Retain As Published flags
%% keyed by the real filter; the Retain Handling option has already acted at
%% subscribe time and is not stored.
remember_sub_ids(Granted, Props, D) ->
    case maps:get(subscription_identifier, Props, undefined) of
        undefined -> D;
        Id when is_integer(Id), Id > 0 ->
            Ids = lists:foldl(fun({Filter, _Code, _NL, _Rap, _RH}, Acc) ->
                                      Acc#{real_filter(Filter) => Id}
                              end, D#st.sub_ids, Granted),
            D#st{sub_ids = Ids};
        _ -> D
    end.

remember_sub_flags(Granted, D) ->
    Flags = lists:foldl(
              fun({Filter, _Code, NL, Rap, _RH}, Acc) ->
                      Acc#{real_filter(Filter) => {NL, Rap}}
              end, D#st.sub_flags, Granted),
    %% A resubscribed filter replaces the old ref entry for the same filter;
    %% the new refs are added by the caller after this.
    Fresh = [real_filter(Filter) || {Filter, _Code, _, _, _} <- Granted],
    Kept = maps:filter(fun(_Ref, F) -> not lists:member(F, Fresh) end,
                       D#st.sub_refs),
    D#st{sub_flags = Flags, sub_refs = Kept}.

%% One queue entry per topic even when several granted filters match it (MQTT
%% §3.3.5 lets a server send duplicates; one message at the strongest granted
%% level is the useful answer). `min(retained qos, granted qos)' is §4.8's rule
%% applied to the replay path.
%%
%% §3.8.3.1 Retain Handling: RH=2 never replays for that filter; RH=1 replays
%% only when no other subscription with the same topic filter already exists
%% (`Existing' is this session's filter map before the SUBSCRIBE). A No Local
%% filter does not replay this connection's own publishes.
enqueue_retained([], _Existing, D) ->
    D;
enqueue_retained(Granted, Existing, D) ->
    Entries = try broker_retain:entries() catch _:_ -> [] end,
    %% `broker_retain:entries/0' is specified to return a list, and the catch
    %% above yields `[]' when the retain app is not up (a bare conn in a unit
    %% test): nothing to replay, and a missing SUBACK-adjacent message is better
    %% than a crashed connection. So `Entries' is always a list here.
    Wanted =
        lists:foldl(
          fun({Filter, GrantedQoS, NL, _Rap, RH}, Acc0) ->
                  case replay_wanted(Filter, RH, Existing) of
                      false ->
                          Acc0;
                      true ->
                          lists:foldl(
                            fun({Topic, Msg}, Acc) ->
                                    case mqtt_filter:matches(Topic, Filter) of
                                        true ->
                                            case NL =:= 1 andalso
                                                 publisher_of(Msg) =:=
                                                   D#st.client_id of
                                                true ->
                                                    Acc;
                                                false ->
                                                    Q = min(GrantedQoS,
                                                            qos_of(Msg)),
                                                    case maps:find(Topic, Acc) of
                                                        {ok, {OldMsg, OldQ}} ->
                                                            Acc#{Topic => {OldMsg,
                                                                           max(OldQ, Q)}};
                                                        error ->
                                                            Acc#{Topic => {Msg, Q}}
                                                    end
                                            end;
                                        false ->
                                            Acc
                                    end
                            end, Acc0, Entries)
                  end
          end, #{}, Granted),
    Queue = [{Topic, Msg, Q}
             || {Topic, {Msg, Q}} <- lists:sort(maps:to_list(Wanted))],
    D#st{retained_queue = D#st.retained_queue ++ Queue}.

%% RH=0 always replays; RH=1 only for a filter the session has not already
%% subscribed to; RH=2 never. `Existing' is the pre-SUBSCRIBE filter set.
replay_wanted(_Filter, 2, _Existing) ->
    false;
replay_wanted(Filter, 1, Existing) ->
    not maps:is_key(real_filter(Filter), Existing);
replay_wanted(_Filter, _RH, _Existing) ->
    true.

qos_of(#broker_message{proto_meta = Meta}) ->
    maps:get(qos, Meta, 0).

%% Send as much of the retained backlog as the in-flight window allows. QoS 0
%% entries never occupy the window, so they always go out in this pass; a full
%% window leaves the rest queued and the next PUBACK/PUBCOMP resumes it.
drain_retained(#st{retained_queue = []} = D) ->
    {state, connected, D};
drain_retained(#st{retained_queue = [{_Topic, Msg, 0} | Rest]} = D) ->
    note_delivery(Msg),
    {AliasProps, D0} = maybe_alias(Msg#broker_message.destination, D),
    D1 = send_frame(publish_bin(0, 0, 1, Msg, undefined, AliasProps, D0), D0),
    drain_retained(D1#st{retained_queue = Rest});
drain_retained(#st{retained_queue = [{Topic, Msg, QoS} | Rest]} = D) ->
    case maps:size(D#st.pending) >= inflight_limit(D) of
        true ->
            %% The peer's window is full. Keep the entry (and the rest) queued.
            {state, connected, D};
        false ->
            {Pid, D1} = take_pid(D),
            %% A retained replay has no {Partition, Offset}, so it never
            %% enters `pending_rev' and can never advance a cursor. It is
            %% marked so a PUBACK/PUBCOMP releases the window only.
            Pos = {retained, Topic},
            D2 = mark_sent_at(Pid, mark_sent(Pid, D1#st{
                     pending = maps:put(Pid, Pos, D1#st.pending),
                     pending_qos = maps:put(Pid, QoS, D1#st.pending_qos),
                     retained_queue = Rest,
                     inflight_dirty = true})),
            note_delivery(Msg),
            {AliasProps, D3} = maybe_alias(Msg#broker_message.destination, D2),
            drain_retained(send_frame(
                             publish_bin(QoS, 0, 1, Msg, Pid, AliasProps, D3), D3))
    end.

%% S2.5 (ADR-017): `$share/{group}/{filter}' becomes a Shared membership; the
%% literal MQTT syntax never reaches the subscription layer. The ref comes back
%% so the conn can map it to the real filter (the QoS 0 push path names refs).
grant(Filter, ReqQoS, D) ->
    case shared_filter(Filter) of
        {shared, Group, Real} ->
            grant_shared(Group, Real, ReqQoS, D);
        invalid ->
            log(warning, "invalid shared filter ~p", [Filter]),
            {128, undefined};
        none ->
            grant_exclusive(Filter, ReqQoS, D)
    end.

grant_exclusive(Filter, ReqQoS, D) ->
    case {mqtt_filter:validate_filter(Filter), ReqQoS =< D#st.max_qos} of
        {ok, true} ->
            case acl_subscribe(Filter, D) of
                deny ->
                    broker_metrics:inc(authz_failures),
                    log(warning, "subscribe not authorized filter=~p", [Filter]),
                    {suback_denied(D), undefined};
                allow ->
                    case broker_subscription:subscribe(
                           D#st.client_id, Filter, ReqQoS,
                           D#st.tenant_id) of
                        {ok, Ref} -> {ReqQoS, Ref};
                        {error, Reason} ->
                            log(warning, "subscribe refused ~p: ~p",
                                [Filter, Reason]),
                            {128, undefined}
                    end
            end;
        {ok, false} ->
            %% E12: an over-cap requested QoS is refused at the SUBACK, never
            %% silently downgraded and never turned into a live subscription.
            log(info, "subscribe ~p qos ~p above max ~p", [Filter, ReqQoS, D#st.max_qos]),
            {128, undefined};
        {{error, Reason}, _} ->
            %% The codec validates filters at parse time, so reaching this clause
            %% means a frame got past `mqtt_frame' with a bad filter in it -- the
            %% 0x80 is the SUBACK's answer either way, and the second element
            %% (over-cap or not) is irrelevant next to an illegal filter.
            log(warning, "invalid filter ~p: ~p", [Filter, Reason]),
            {128, undefined}
    end.

grant_shared(Group, Real, ReqQoS, D) ->
    case {mqtt_filter:validate_filter(Real), ReqQoS =< D#st.max_qos} of
        {ok, true} ->
            case acl_subscribe(Real, D) of
                deny ->
                    broker_metrics:inc(authz_failures),
                    log(warning, "shared subscribe not authorized ~p/~p",
                        [Group, Real]),
                    {suback_denied(D), undefined};
                allow ->
                    case broker_subscription:join(
                           shared, Group, D#st.client_id, Real, ReqQoS,
                           D#st.tenant_id) of
                        {ok, Ref} -> {ReqQoS, Ref};
                        {error, Reason} ->
                            log(warning, "shared join refused ~p/~p: ~p",
                                [Group, Real, Reason]),
                            {128, undefined}
                    end
            end;
        {ok, false} ->
            log(info, "shared subscribe ~p qos ~p above max ~p",
                [Real, ReqQoS, D#st.max_qos]),
            {128, undefined};
        {{error, Reason}, _} ->
            log(warning, "invalid shared filter ~p/~p: ~p", [Group, Real, Reason]),
            {128, undefined}
    end.

%% `$share/{group}/{filter}': a non-empty group with no wildcards and a
%% non-empty, valid real filter. Anything else is a protocol error we refuse
%% with SUBACK 0x80 rather than guess at.
shared_filter(<<"$share/", Rest/binary>>) ->
    case binary:split(Rest, <<"/">>) of
        [Group, Real] when Group =/= <<>>, Real =/= <<>> ->
            case binary:match(Group, [<<"+">>, <<"#">>]) of
                nomatch ->
                    case mqtt_filter:validate_filter(Real) of
                        ok -> {shared, Group, Real};
                        _ -> invalid
                    end;
                _ ->
                    invalid
            end;
        _ ->
            invalid
    end;
shared_filter(_) ->
    none.

%% The identifier map is keyed by the real filter, so `$share/g/t' and `t' do
%% not collide.
real_filter(Filter) ->
    case shared_filter(Filter) of
        {shared, _Group, Real} -> Real;
        _ -> Filter
    end.

handle_unsubscribe(#unsubscribe{packet_id = Pid, topics = Filters}, D0) ->
    lists:foreach(fun(Filter) -> unsubscribe_one(Filter, D0) end, Filters),
    %% The §3.8.3.1 flags and the Subscription Identifier belong to the
    %% subscription, so UNSUBSCRIBE drops them with it (a later resubscribe
    %% with different options must not inherit the old ones).
    Forgotten = [real_filter(F) || F <- Filters],
    D = D0#st{sub_ids = maps:without(Forgotten, D0#st.sub_ids),
              sub_flags = maps:without(Forgotten, D0#st.sub_flags),
              sub_refs = maps:filter(fun(_Ref, F) ->
                                             not lists:member(F, Forgotten)
                                     end, D0#st.sub_refs)},
    %% pending is deliberately NOT pruned: a dead subscription's ack is an
    %% idempotent no-op (worker §ack), and pruning here would race the pull loop
    %% that read the subscription set one moment earlier.
    {state, connected,
     send_frame(unsuback_bin(Pid, length(Filters), D), D)}.

%% S2.5: `$share/{group}/{filter}' removes the consumer from the group; the
%% group itself only dies with its last member (ADR-019 §19.2).
unsubscribe_one(Filter, D) ->
    case shared_filter(Filter) of
        {shared, Group, Real} ->
            _ = try
                broker_subscription:leave({shared, Group, Real},
                D#st.client_id)
            catch
                _:_ -> ok
            end,
            ok;
        invalid ->
            ok;
        none ->
            _ = broker_subscription:unsubscribe(D#st.client_id, Filter),
            ok
    end.

%%%_* PUBACK / PUBREC / PUBREL / PUBCOMP inbound ------------------------------
%%
%% Four frames, three regimes (ADR-012 + ADR-018 §18.3):
%%
%%   * PUBACK   -- closes an outbound QoS 1 delivery; only then may the cursor
%%                 move. A PUBACK for a QoS 2 entry is a peer bug: warn, ignore.
%%   * PUBREC   -- outbound QoS 2 reaches its second stage: reply PUBREL, keep
%%                 the entry (the cursor still waits for PUBCOMP).
%%   * PUBREL   -- inbound QoS 2 reaches its last stage: reply PUBCOMP.
%%   * PUBCOMP  -- outbound QoS 2 done: NOW the cursor moves.
%%
%% Unknown packet ids follow R2: answer idempotently, never disconnect, never
%% advance a cursor. A crash that lost the handshake state must not turn a
%% recoverable duplicate into a permanent reconnect loop.

handle_puback(Pid, #st{pending = Pending} = D) ->
    broker_metrics:inc(ack_total),
    case maps:find(Pid, Pending) of
        error ->
            %% A late ack for an already-cleared packet, or a bogus one:
            %% at-least-once delivery does not reward a disconnect.
            log(info, "puback ~p matched nothing", [Pid]),
            {state, connected, D};
        {ok, {retained, _Topic} = Pos} ->
            %% A retained replay: release the window, never a cursor.
            _ = Pos,
            finish_ack(Pid, D);
        {ok, {Refs, {P, O} = Pos}} ->
            case maps:get(Pid, D#st.pending_qos, 1) of
                2 ->
                    %% The peer answered a QoS 2 PUBLISH with PUBACK. Its state
                    %% machine is wrong; moving the cursor here would drop the
                    %% message it has not completed.
                    log(warning, "puback for a QoS 2 delivery pid=~p ignored", [Pid]),
                    {state, connected, D};
                1 ->
                    D1 = release_pid(Pid, Pos, D),
                    lists:foreach(fun(Ref) -> ack_skip(Ref, P, O, D#st.client_id) end, Refs),
                    after_release(D1)
            end
    end.

%% Outbound QoS 2, stage 1 -> 2. The entry stays in `pending' so PUBCOMP can
%% still find the cursor it owes.
handle_pubrec(Pid, #st{pending = Pending} = D) ->
    case maps:find(Pid, Pending) of
        error ->
            %% R2: the peer believes we sent a QoS 2 PUBLISH it has already
            %% PUBREC'd. Answering PUBREL lets it finish instead of retrying
            %% into a closed connection forever.
            log(info, "pubrec ~p matched nothing, replying pubrel", [Pid]),
            {state, connected, send_frame(enc(#pubrel{packet_id = Pid}, D), D)};
        {ok, _Pos} ->
            case maps:get(Pid, D#st.pending_qos, 1) of
                2 ->
                    reply_pubrel(Pid, D);
                1 ->
                    %% We never sent a QoS 2 PUBLISH under this id: advancing
                    %% the peer into PUBREL would complete a handshake that
                    %% does not exist on our side.
                    log(warning, "pubrec ~p for a QoS 1 delivery ignored", [Pid]),
                    {state, connected, D}
            end
    end.

reply_pubrel(Pid, #st{released = Released} = D) ->
    D1 = D#st{released = Released#{Pid => true}, inflight_dirty = true},
    {state, connected, send_frame(enc(#pubrel{packet_id = Pid}, D1), D1)}.

handle_pubrel(Pid, #st{received = Received} = D) ->
    case maps:take(Pid, Received) of
        {true, Rest} ->
            %% The inbound QoS 2 message completed. It was delivered at
            %% PUBLISH time (Method A, R5), so there is no cursor here.
            D1 = D#st{received = Rest, inflight_dirty = true},
            {state, connected,
             maybe_snapshot(send_frame(enc(#pubcomp{packet_id = Pid}, D1), D1))};
        error ->
            %% R1: a PUBREL for an id we no longer know (a crash ate the
            %% `received' entry, or a duplicate after reconnect). PUBCOMP is
            %% its idempotent answer; disconnecting would loop the client.
            log(info, "pubrel ~p matched nothing, replying pubcomp", [Pid]),
            {state, connected, send_frame(enc(#pubcomp{packet_id = Pid}, D), D)}
    end.

handle_pubcomp(Pid, #st{pending = Pending} = D) ->
    broker_metrics:inc(ack_total),
    case {maps:find(Pid, Pending), maps:is_key(Pid, D#st.released)} of
        {{ok, {retained, _Topic}}, true} ->
            finish_ack(Pid, D);
        {{ok, {Refs, {P, O} = Pos}}, true} ->
            D1 = release_pid(Pid, Pos, D),
            lists:foreach(fun(Ref) -> ack_skip(Ref, P, O, D#st.client_id) end, Refs),
            after_release(D1);
        _ ->
            %% R2: unknown, or a PUBCOMP for an entry that never entered the
            %% released stage. Nothing to advance; never a disconnect.
            log(info, "pubcomp ~p matched nothing", [Pid]),
            {state, connected, D}
    end.

%% Drop every trace of an outbound delivery: the entry, its level, its release
%% mark and its reverse index. Nothing here touches a cursor.
release_pid(Pid, Pos, D) ->
    observe_ack(Pid, D),
    D#st{pending = maps:remove(Pid, D#st.pending),
         pending_qos = maps:remove(Pid, D#st.pending_qos),
         released = maps:remove(Pid, D#st.released),
         pending_rev = remove_rev(D#st.pending_rev, Pos, Pid),
         sent = maps:remove(Pid, D#st.sent),
         sent_at = maps:remove(Pid, D#st.sent_at),
         retry_reported = maps:remove(Pid, D#st.retry_reported),
         inflight_dirty = true}.

%% Window-only release (retained replay) followed by the rest of the backlog.
finish_ack(Pid, D) ->
    D1 = release_pid(Pid, maps:get(Pid, D#st.pending), D),
    drain_retained(maybe_snapshot(D1)).

%% A freed window slot is the only thing that can resume a retained backlog
%% that stopped on a full window, so every ack path funnels through here.
after_release(D) ->
    %% `drain_retained/1' only ever answers `{state, connected, _}' -- it either
    %% sends what fits or stops draining with the queue intact -- so there is one
    %% shape to handle, not two.
    {state, connected, D1} = drain_retained(D),
    schedule_round(maybe_snapshot(D1)).

remove_rev(Rev, Pos, Pid) ->
    case maps:get(Pos, Rev, undefined) of
        Pid -> maps:remove(Pos, Rev);
        _ -> Rev
    end.

observe_ack(Pid, #st{sent_at = At}) ->
    case maps:get(Pid, At, undefined) of
        T when is_integer(T) ->
            broker_metrics:observe(
              ack_latency_us, max(0, erlang:monotonic_time(microsecond) - T));
        _ ->
            ok
    end.

%%%_* Pull round (the in-conn dispatcher) -------------------------------------

wake(connected, D) -> schedule_round(D);
wake(StateName, D) -> {state, StateName, D}.

schedule_round(#st{round_ref = undefined} = D) ->
    Ref = make_ref(),
    self() ! {round_t, Ref},
    {state, connected, D#st{round_ref = Ref}};
schedule_round(D) ->
    %% a round is already scheduled; it will see the state as it is then
    {state, connected, D}.

%% The poll tick is the lost-wakeup backstop (J6: wakes may vanish): every
%% processed event re-arms it, and a tick that raced a re-arm is dropped by the
%% ref guard.
arm_poll(connected, #st{poll_ref = undefined} = D) ->
    Ref = make_ref(),
    _ = erlang:send_after(opt(pull_poll_interval_ms, 1000, D), self(), {poll_t, Ref}),
    D#st{poll_ref = Ref};
arm_poll(_StateName, D) ->
    D.

pull_round(D0) ->
    try
        D0a = report_ack_timeouts(D0),
        {MailboxLen, D0b} = report_backpressure(D0a),
        case consumer_verdict(MailboxLen, D0b) of
            {pause, Why} ->
                %% S2-G (design §4.7): do not read a page this connection cannot
                %% deliver. The poll tick (and every wake) retries, so a pause is
                %% temporary; the round is simply not re-scheduled from here,
                %% which is what keeps a throttled conn from spinning.
                broker_metrics:inc(backpressure_pauses),
                log(info, "pull round paused (~p) mailbox=~p inflight=~p",
                    [Why, MailboxLen, maps:size(D0b#st.pending)]),
                {state, connected, maybe_snapshot(D0b)};
            ok ->
                D = D0b#st{round_no = D0b#st.round_no + 1},
                Subs = broker_subscription:subscriptions(D#st.client_id),
                %% One partition per round, rotated by the round number: a deep
                %% backlog on P0 cannot starve P3 (plan §pull loop step 4).
                case pull_sweep(rotate(D#st.partitions, D#st.round_no), Subs, D) of
                    %% The round's OWN state is what continues: a sweep that sent
                    %% three deliveries and threaded {progress, D3} back into
                    %% `schedule_round(D)' would forget the packet ids it just
                    %% allocated and never see a PUBACK for them.
                    %%
                    %% R7: a new delivery is new in-flight state, so the round
                    %% schedules the blob write (coalesced by `maybe_snapshot').
                    %% Without this the snapshot would only be written when an
                    %% ack arrived or at terminate/3, and a held PUBACK would
                    %% leave the blob stale.
                    {progress, D1} -> schedule_round(maybe_snapshot(D1));
                    {_verdict, D1} -> {state, connected, maybe_snapshot(D1)}
                end
        end
    catch
        Class:Reason:Stack ->
            %% The worker-restart window: those protected tables briefly vanish
            %% (plan risk 3). The poll tick is the recovery path.
            log(warning, "pull round failed ~p:~p ~p", [Class, Reason, Stack]),
            {state, connected, D0}
    end.

%% S2-G: the pull-round permit. The mailbox is checked first because an inbox
%% that is already over the limit is not helped by one more page, no matter how
%% empty the in-flight window looks. Both limits come from config: `0' disables
%% the mailbox check, while `max_inflight' is a window size and `0' still means
%% "deliver nothing" (mqtt_backpressure documents the asymmetry).
consumer_verdict(MailboxLen, #st{pending = Pending} = D) ->
    mqtt_backpressure:consumer(
      MailboxLen, maps:size(Pending),
      #{mailbox => opt(pull_mailbox_limit, 1000, D),
        inflight => inflight_limit(D)}).

%% S2.5 (ADR-017 §17.3): the outbound window is the server cap bounded by the
%% peer's CONNECT Receive Maximum. A v5 client that says 5 must never see a
%% sixth unacknowledged PUBLISH; 3.1.1 has no such property and keeps using
%% `max_inflight' alone (its default 65535 makes the min a no-op).
inflight_limit(#st{receive_maximum = RM} = D) ->
    max(0, min(opt(max_inflight, 64, D), RM)).

%% The two gauges are cross-process sums: each connection reports only its own
%% delta, and terminate/3 hands the remainder back. Reading the queue length is
%% one BIF per round, not per message.
report_backpressure(#st{reported_mailbox = RM, reported_inflight = RI} = D) ->
    MailboxLen = mailbox_len(),
    Inflight = maps:size(D#st.pending),
    _ = report_gauge(conn_mailbox_len, MailboxLen - RM),
    _ = report_gauge(conn_inflight, Inflight - RI),
    {MailboxLen, D#st{reported_mailbox = MailboxLen, reported_inflight = Inflight}}.

mailbox_len() ->
    case erlang:process_info(self(), message_queue_len) of
        {message_queue_len, N} when is_integer(N) -> N;
        _ -> 0
    end.

report_gauge(_Key, 0) ->
    ok;
report_gauge(Key, Delta) ->
    _ = broker_metrics:gauge_add(Key, Delta),
    ok.

%% The sweep carries the state through the partitions it visits: a delivery made
%% in P0 is still a delivery when P1 is looked at (and when the round stops early
%% on a verdict that is not `idle').
pull_sweep([P | Rest], Subs, D) ->
    {Verdict, D1} = pull_partition(P, subs_for(P, Subs, D#st.client_id), D),
    case Verdict of
        idle -> pull_sweep(Rest, Subs, D1);
        Other -> {Other, D1}
    end;
pull_sweep([], _Subs, D) ->
    {idle, D}.

rotate(Ps, N) ->
    Start = N rem max(1, length(Ps)),
    lists:nthtail(Start, Ps) ++ lists:sublist(Ps, Start).

%% The subscription rows this conn serves in P, with the two things the pull loop
%% needs: that sub's read position and its kind. `subscriptions/1' is re-read
%% every round (it is a protected ETS read), which is also how an UNSUBSCRIBE that
%% raced us gets digested.
%%
%% A failover member that is not the active one is dropped here, before any read:
%% a standby must not pull, must not claim and must not ack (ADR-019 §19.4). Its
%% connection stays up only so that the next election finds it attached.
subs_for(P, Subs, ClientId) ->
    lists:filtermap(
      fun(#{sub_ref := Ref, kind := Kind, filter := Filter, qos := QoS,
            cursors := Cursors}) ->
              case lists:keyfind(P, 1, Cursors) of
                  {P, Offset} ->
                      case serving(Kind, Ref, ClientId) of
                          true -> {true, #{ref => Ref, kind => Kind,
                                           filter => Filter, qos => QoS,
                                           cursor => Offset}};
                          false -> false
                      end;
                  false ->
                      false
              end
      end, Subs).

serving(failover, Ref, ClientId) ->
    broker_subscription:role(Ref, ClientId) =:= active;
serving(_Kind, _Ref, _ClientId) ->
    true.

%% One partition per round, split by kind: the plain rows share one read position
%% (their min) and the shared rows own disjoint claimed pages. Two loops, because
%% the question they answer is different -- "where does this subscriber read from"
%% versus "which offsets did the group hand me".
pull_partition(_P, [], D) ->
    idle_verdict(D);
pull_partition(P, Rows, D) ->
    {Plain, Shared} = lists:partition(fun(#{kind := K}) -> K =/= shared end, Rows),
    {V1, D1} = pull_plain(P, Plain, D),
    {V2, D2} = pull_shared(P, Shared, D1),
    {unrank(max(rank(V1), rank(V2))), D2}.

pull_plain(_P, [], D) ->
    idle_verdict(D);
pull_plain(P, Rows, D) ->
    %% The cursor is the only read position (J6), and the union of this client's
    %% cursors in P is exactly `min' of them: everything above it has been asked
    %% for by somebody. Per-message relevance is decided by each row's own
    %% cursor, not by this start.
    Start = lists:min([Cursor || #{cursor := Cursor} <- Rows]),
    case read_page(P, Start, D) of
        {ok, [], _Next} ->
            idle_verdict(D);
        {ok, Page, _Next} ->
            {D1, Rank} = lists:foldl(
              fun({Offset, Msg}, {DAcc, RAcc}) ->
                      {DAcc2, V} = handle_stored(P, Offset, Msg, Rows, DAcc),
                      {DAcc2, max(RAcc, rank(V))}
              end, {D, 0}, Page),
            {unrank(Rank), D1};
        {error, Reason} ->
            log(warning, "read_from(~p, ~p) failed ~p", [P, Start, Reason]),
            idle_verdict(D)
    end.

%% ADR-019 §19.1: a shared member does not read from the cursor -- it claims a
%% page and reads exactly those offsets. Claiming is a worker call because two
%% members must never be handed the same offset; the read itself stays here in
%% the caller's process, like every other read on the pull path.
pull_shared(_P, [], D) ->
    idle_verdict(D);
pull_shared(P, Rows, D) ->
    lists:foldl(
      fun(#{ref := Ref, filter := Filter, qos := QoS}, {VAcc, DAcc}) ->
              {V, DAcc2} = claim_and_pull(P, Ref, Filter, QoS, DAcc),
              {unrank(max(rank(VAcc), rank(V))), DAcc2}
      end, {idle, D}, Rows).

claim_and_pull(P, Ref, Filter, SubQoS, D) ->
    ClientId = D#st.client_id,
    try broker_subscription:claim(Ref, P, opt(pull_page_limit, 32, D),
                                  ClientId) of
        {ok, []} ->
            %% The tail: the group has nothing unassigned. Not an error.
            {idle, D};
        {ok, Offsets} ->
            deliver_claimed(P, Ref, Filter, SubQoS, Offsets, D);
        {error, overflow} ->
            %% shared_state_max. The worker already counted it; back off until
            %% an ack frees the window (bounded rejection, ADR-019 §19.1).
            log(info, "shared window full on ~p ~p", [Ref, P]),
            {stalled, D};
        {error, Reason} ->
            log(warning, "claim ~p ~p failed ~p", [Ref, P, Reason]),
            {idle, D}
    catch
        Class:Reason ->
            log(warning, "claim ~p ~p crashed ~p:~p", [Ref, P, Class, Reason]),
            {idle, D}
    end.

deliver_claimed(P, Ref, Filter, SubQoS, Offsets, D) ->
    Page = read_claimed(P, Offsets, D),
    %% ADR-019 §19.5: the storage high watermark is a *reservation*, so a claim
    %% can name an offset whose append has not been flushed yet -- and an offset
    %% we never read can never be acked, which would leave `low' pinned forever.
    %% Anything the page did not actually contain goes back to the pool here and
    %% is re-issued by a later claim (the append's wake is what brings the next
    %% round). This is not a retry timer: the message was never delivered, so
    %% there is nothing to count.
    Read = [O || {O, _Msg} <- Page],
    Missing = Offsets -- Read,
    case Missing of
        [] -> ok;
        _ ->
            broker_metrics:inc(shared_claim_rollbacks),
            _ = try
                broker_subscription:release(Ref, P, Missing, D#st.client_id)
            catch
                _:_ -> ok
            end
    end,
    {Rank, D1} =
        lists:foldl(
          fun({Offset, Msg}, {RAcc, DAcc}) ->
                  {DAcc2, V} = handle_claimed(P, Offset, Msg, Ref, Filter, SubQoS, DAcc),
                  {max(RAcc, rank(V)), DAcc2}
          end, {0, D}, Page),
    case {Page, Missing} of
        %% Nothing was readable this round and the whole page went back: stall
        %% the round instead of claiming every partition again. A wake or the
        %% poll tick brings the next attempt.
        {[], [_ | _]} -> {stalled, D1};
        _ -> {unrank(Rank), D1}
    end.

%% The claimed offsets are ascending and may be non-contiguous (holes are offsets
%% another member holds or ones already acked out of order), so they are read as
%% one page per contiguous run -- a wide hole between two claims must not turn
%% into one giant read.
read_claimed(P, Offsets, D) ->
    lists:flatmap(fun(Run) -> read_run(P, Run, D) end, contiguous_runs(Offsets)).

read_run(P, [First | _] = Run, D) ->
    case read_page(P, First, length(Run), D) of
        {ok, Page, _Next} -> Page;
        {error, Reason} ->
            %% The claimed offsets stay assigned to this member until the
            %% connection dies (that is what releases them, §19.2), so a failed
            %% read costs a stalled group, never a dropped message or a `low'
            %% that jumps over one.
            log(warning, "read_from(~p, ~p) failed ~p", [P, First, Reason]),
            []
    end;
read_run(_P, [], _D) ->
    [].

contiguous_runs([O | Rest]) ->
    contiguous_runs(Rest, O, O, []).

contiguous_runs([O | Rest], RunStart, Prev, Acc) when O =:= Prev + 1 ->
    contiguous_runs(Rest, RunStart, O, Acc);
contiguous_runs([O | Rest], RunStart, Prev, Acc) ->
    contiguous_runs(Rest, O, O, [run(RunStart, Prev) | Acc]);
contiguous_runs([], RunStart, Prev, Acc) ->
    lists:reverse([run(RunStart, Prev) | Acc]).

run(First, Last) ->
    lists:seq(First, Last).

idle_verdict(D) -> {idle, D}.

%% progress > stalled > idle: a page that moved any cursor earns another round,
%% a page whose only news is a full in-flight window waits for a PUBACK or the
%% poll tick, and a page of pure resends earns nothing -- that ranking is what
%% keeps a DUP storm from burning rounds.
rank(idle) -> 0;
rank(stalled) -> 1;
rank(progress) -> 2.

unrank(0) -> idle;
unrank(1) -> stalled;
unrank(2) -> progress.

read_page(P, From, D) ->
    read_page(P, From, opt(pull_page_limit, 32, D), D).

read_page(P, From, Limit, _D) ->
    try broker_queue:read_from(P, From, Limit) of
        {ok, Page, Next} when is_list(Page) -> {ok, Page, Next};
        {error, {stale_handle, _, _, _, _}} ->
            %% broker_queue repairs its registry synchronously before
            %% returning, so one immediate re-read is legitimate; if that also
            %% fails the round gives up and the poll tick retries.
            try broker_queue:read_from(P, From, Limit) of
                {ok, Page2, Next2} when is_list(Page2) ->
                    {ok, Page2, Next2};
                Other ->
                    {error, Other}
            catch
                Class:Reason -> {error, {Class, Reason}}
            end;
        Other ->
            {error, Other}
    catch
        Class:Reason -> {error, {Class, Reason}}
    end.

%%%_* One stored message, every subscribing filter (pull path) ----------------

handle_stored(P, O, Msg, Rows, D) ->
    case expired(Msg) of
        true ->
            %% ADR-015 §15.4 (S2-E E-3): an expired message is not delivered, but
            %% it must still leave every cursor, or the committed watermark pins
            %% on it forever. The reader filters because `read_from/3' is frozen
            %% (ADR-011) to return the log's contiguous records.
            broker_metrics:inc(ttl_expired_total),
            lists:foreach(fun(#{ref := Ref}) ->
                                  ack_skip(Ref, P, O, D#st.client_id)
                          end, Rows),
            {D, progress};
        false ->
            handle_stored1(P, O, Msg, Rows, D)
    end.

handle_stored1(P, O, Msg, Rows, D0) ->
    Topic = Msg#broker_message.destination,
    %% §3.8.3.1: a No Local subscription of this connection never receives the
    %% connection's own publishes -- the offset is still consumed (the cursor
    %% must move), only the delivery is suppressed.
    Own = publisher_of(Msg) =:= D0#st.client_id,
    {Hits, Skips, Others, D} =
        lists:foldl(
          fun(#{ref := Ref, filter := Filter, qos := QoS, cursor := Cursor},
              {H, S, Ot, Acc})
                when Cursor =< O ->
                  %% The pull path is where refs meet filters; refresh the
                  %% ref map here so the QoS 0 push can apply No Local exactly.
                  Acc1 = Acc#st{sub_refs =
                                    (Acc#st.sub_refs)#{Ref => real_filter(Filter)}},
                  case mqtt_filter:matches(Topic, Filter) of
                      true ->
                          case Own andalso nl_of(Filter, Acc1) =:= 1 of
                              true -> {H, [Ref | S], Ot, Acc1};
                              false -> {[{Ref, QoS, Filter} | H], S, Ot, Acc1}
                          end;
                      false -> {H, S, [Ref | Ot], Acc1}
                  end;
             (_Row, Acc) ->
                  Acc
          end, {[], [], [], D0}, Rows),
    case Hits of
        [] when Skips =:= [], Others =:= [] ->
            {D, idle};
        [] ->
            %% read-and-skip: non-matching (and No-Local-suppressed) traffic
            %% still has to advance every cursor in P, or the committed
            %% watermark pins at the first unrelated message forever (K6).
            lists:foreach(fun(Ref) -> ack_skip(Ref, P, O, D#st.client_id) end,
                          Others ++ Skips),
            {D, progress};
        _ ->
            Refs = [Ref || {Ref, _Q, _F} <- Hits],
            %% §4.8: the delivery level is the message's own level capped by the
            %% max QoS of the subscriptions that HIT it. Since S2-C the stored
            %% message's level can be 0, 1 or 2, so this is a real `min', not
            %% the old constant 1.
            SubMax = lists:max([Q || {_Ref, Q, _F} <- Hits]),
            case min(SubMax, qos_of(Msg)) of
                0 ->
                    lists:foreach(fun(Ref) -> ack_skip(Ref, P, O, D#st.client_id) end,
                                  Others ++ Skips ++ Refs),
                    note_delivery(Msg),
                    {send_frame(publish_bin(0, 0, Msg, undefined, D), D), progress};
                DeliverQoS ->
                    deliver(P, O, Msg, DeliverQoS, Refs, Others ++ Skips, D)
            end
    end.

%% One offset this member CLAIMED on a shared subscription (ADR-019 §19.1). Two
%% differences from the plain path:
%%
%%   * the offset is already ours, so the only ack question is *when*, never
%%     *whether* -- a claimed offset that does not match the filter must still be
%%     acked, or `low' pins on traffic this consumer was never going to see;
%%   * one ref, not a set: the claim was made for exactly this subscription.
handle_claimed(P, O, Msg, Ref, Filter, SubQoS, D) ->
    case expired(Msg) of
        true ->
            broker_metrics:inc(ttl_expired_total),
            ack_skip(Ref, P, O, D#st.client_id),
            {D, progress};
        false ->
            handle_claimed1(P, O, Msg, Ref, Filter, SubQoS, D)
    end.

handle_claimed1(P, O, Msg, Ref, Filter, SubQoS, D0) ->
    Topic = Msg#broker_message.destination,
    D = D0#st{sub_refs = (D0#st.sub_refs)#{Ref => real_filter(Filter)}},
    case mqtt_filter:matches(Topic, Filter) of
        false ->
            ack_skip(Ref, P, O, D#st.client_id),
            {D, progress};
        true ->
            %% No Local is a protocol error on a shared subscription, so the
            %% claim path only needs the flag map for RAP; the publish_bin
            %% retain computation reads it by filter.
            case min(SubQoS, qos_of(Msg)) of
                0 ->
                    ack_skip(Ref, P, O, D#st.client_id),
                    note_delivery(Msg),
                    {AliasProps, D1} = maybe_alias(Topic, D),
                    {send_frame(publish_bin(0, 0, 0, Msg, undefined, AliasProps, D1),
                                D1), progress};
                DeliverQoS ->
                    deliver(P, O, Msg, DeliverQoS, [Ref], [], D)
            end
    end.

%% One delivery at the level this client granted. The three cases differ only in
%% what the peer owes back: nothing (QoS 0), PUBACK (QoS 1), or
%% PUBREC->PUBCOMP (QoS 2).
deliver(P, O, Msg, DeliverQoS, Refs, Others, D) ->
    Pos = {P, O},
    lists:foreach(fun(Ref) -> ack_skip(Ref, P, O, D#st.client_id) end, Others),
    case maps:get(Pos, D#st.pending_rev, undefined) of
        Pid when is_integer(Pid) ->
            %% Already in flight for this {Partition, Offset}: either restored
            %% from the blob after a reconnect, or held here because its ack has
            %% not arrived (that sub's cursor is still at O, which is what made
            %% this page start here).
            case maps:is_key(Pid, D#st.sent) of
                true ->
                    %% This connection already put it on the wire. The cursor has
                    %% not moved, so every round lands here again -- and resending
                    %% on each of them would be a retry timer S1 does not have:
                    %% §4.1's redelivery is the RECONNECT path, which starts with
                    %% an empty `sent' set. Silent, and not progress.
                    {D, idle};
                false ->
                    resend(Pid, P, O, Msg, D)
            end;
        undefined ->
            case maps:size(D#st.pending) >= inflight_limit(D) of
                true ->
                    %% The window is full: the cursor stays at O, so the next
                    %% round lands here again. Not backpressure -- the peer just
                    %% sees a stall (L10; S2 adds slow-consumer isolation).
                    {D, stalled};
                false ->
                    {Pid, D1} = take_pid(D),
                    D2 = mark_sent_at(Pid, mark_sent(Pid, D1#st{
                             pending = maps:put(Pid, {Refs, Pos}, D1#st.pending),
                             pending_qos = maps:put(Pid, DeliverQoS,
                                                    D1#st.pending_qos),
                             pending_rev = maps:put(Pos, Pid, D1#st.pending_rev),
                             inflight_dirty = true})),
                    note_delivery(Msg),
                    {AliasProps, D3} =
                        maybe_alias(Msg#broker_message.destination, D2),
                    {send_frame(
                       publish_bin(DeliverQoS, 0, 0, Msg, Pid, AliasProps, D3),
                       D3), progress}
            end
    end.

%% R7: the SAME packet_id with DUP=1 -- a fresh id would defeat the client's
%% duplicate check. Two shapes:
%%
%%   * restored and already PUBREC'd (`released'): the peer is past PUBLISH, so
%%     only PUBREL is owed. Re-PUBLISHing would restart a handshake it has
%%     already half-completed (ADR-018 §18.3 R3).
%%   * everything else: re-PUBLISH at the level recorded in `pending_qos', which
%%     is what keeps a QoS 2 delivery from being downgraded to QoS 1 on resend.
resend(Pid, _P, _O, Msg, D) ->
    case maps:is_key(Pid, D#st.released) of
        true ->
            %% Mark it sent so the next round does not repeat the PUBREL every
            %% poll tick; the peer's PUBCOMP is the only thing that can finish it.
            {send_frame(enc(#pubrel{packet_id = Pid}, D),
                        mark_sent_at(Pid, mark_sent(Pid, D))), idle};
        false ->
            QoS = maps:get(Pid, D#st.pending_qos, 1),
            note_delivery(Msg),
            {AliasProps, D1} = maybe_alias(Msg#broker_message.destination, D),
            {send_frame(publish_bin(QoS, 1, 0, Msg, Pid, AliasProps, D1),
                        mark_sent_at(Pid, mark_sent(Pid, D1))), idle}
    end.

mark_sent(Pid, #st{sent = Sent} = D) ->
    D#st{sent = Sent#{Pid => true}}.

mark_sent_at(Pid, #st{sent_at = At} = D) ->
    D#st{sent_at = At#{Pid => erlang:monotonic_time(microsecond)}}.

%% A PUBLISH frame hit the wire. `created_at' is the broker's receive time in
%% milliseconds, so the latency is (now - created) in microseconds -- the path
%% from accept to wire, not just the pull loop.
note_delivery(Msg) ->
    broker_metrics:inc(deliver_total),
    Created = Msg#broker_message.created_at,
    broker_metrics:observe(
      deliver_latency_us,
      max(0, erlang:system_time(microsecond) - Created * 1000)).

%% ADR-018 §18.3 R4: the outbound id space is `1..65535' and wraps. A wrapped
%% id that is still live in `pending' would alias two deliveries; scan forward
%% for a free one, and treat exhaustion (every id outstanding, i.e. max_inflight
%% >= 65535) as a programming error rather than a silent alias.
take_pid(#st{pending = Pending} = D) ->
    take_pid(D#st.next_pid, Pending, 0, D).

take_pid(_N, _Pending, 65536, _D) ->
    erlang:error(no_free_packet_id);
take_pid(N, Pending, Tries, D) ->
    case maps:is_key(N, Pending) of
        false -> {N, D#st{next_pid = next_pid_after(N)}};
        true -> take_pid(next_pid_after(N), Pending, Tries + 1, D)
    end.

next_pid_after(65535) -> 1;
next_pid_after(N) -> N + 1.

publish_bin(QoS, Dup, Msg, Pid, D) ->
    publish_bin(QoS, Dup, 0, Msg, Pid, D).

%% MQ-04 §3.3.3.1: an outbound PUBLISH may carry a broker-assigned Topic Alias.
%% `AliasProps' is the (possibly empty) map `maybe_alias/2' produced for this
%% topic on THIS connection; it is merged over the computed props so the alias
%% travels with the real topic name (a v5 peer uses the alias to elide the name
%% on repeat publishes).
publish_bin(QoS, Dup, RetainFlag, Msg, Pid, D) ->
    publish_bin(QoS, Dup, RetainFlag, Msg, Pid, #{}, D).

publish_bin(QoS, Dup, RetainFlag, Msg, Pid, AliasProps, D) ->
    Topic = Msg#broker_message.destination,
    Retain = case RetainFlag of
                 1 -> 1;
                 _ -> rap_retain(Topic, Msg, D)
             end,
    Props0 = maps:merge(publish_props(Msg), AliasProps),
    %% §3.3.4 (MQTT-3.3.4-4): one copy carries the Subscription Identifiers of
    %% every matching subscription that is not No-Local-suppressed.
    Props = case matching_ids(Topic, Msg, D) of
                [] -> Props0;
                Ids -> Props0#{subscription_identifier => Ids}
            end,
    enc(#publish{qos = QoS, dup = Dup, retain = Retain,
                 topic = Topic,
                 packet_id = Pid,
                 payload = Msg#broker_message.payload,
                 props = Props}, D).

%% MQ-04 §3.3.2.3.4: assign (or reuse) a Topic Alias for `Topic' on this outbound
%% connection. Returns the prop map to merge into the PUBLISH and the state with
%% `alias_out'/`next_alias_out' advanced. Off for 3.1.1, or when the client
%% offered no Topic Alias Maximum in its own CONNECT (`peer_alias_max = 0'):
%% §3.3.2.3.4 MQTT-3.3.2-11 forbids sending an alias above that value, so the
%% broker sends none at all. Once it has handed out `peer_alias_max' aliases it
%% stops (no reclaim).
maybe_alias(Topic, #st{proto_level = 5, peer_alias_max = Max} = D)
  when Max > 0 ->
    case D#st.alias_out of
        #{Topic := Alias} ->
            {#{topic_alias => Alias}, D};
        _ ->
            Next = D#st.next_alias_out,
            case Next =< Max of
                true ->
                    {#{topic_alias => Next},
                     D#st{alias_out = maps:put(Topic, Next, D#st.alias_out),
                          next_alias_out = Next + 1}};
                false ->
                    {#{}, D}
            end
    end;
maybe_alias(_Topic, D) ->
    {#{}, D}.

matching_ids(Topic, Msg, #st{sub_ids = Ids, sub_flags = Flags} = D) ->
    Own = publisher_of(Msg) =:= D#st.client_id,
    lists:usort(
      [Id || {F, Id} <- maps:to_list(Ids),
             mqtt_filter:matches(Topic, F),
             not (Own andalso nl_flag(F, Flags) =:= 1)]).

%% Retain As Published: any matching subscription that set the bit keeps the
%% message's original retain flag; no match means a live subscriber sees 0.
rap_retain(Topic, Msg, #st{sub_flags = Flags} = D) ->
    Own = publisher_of(Msg) =:= D#st.client_id,
    Rap = [true || {F, {_NL, R}} <- maps:to_list(Flags),
                   R =:= 1, mqtt_filter:matches(Topic, F),
                   not (Own andalso nl_flag(F, Flags) =:= 1)],
    case Rap of
        [] -> 0;
        _ -> meta_retain(Msg)
    end.

meta_retain(#broker_message{proto_meta = Meta}) ->
    maps:get(retain, Meta, 0).

publisher_of(#broker_message{proto_meta = Meta}) ->
    maps:get(client_id, Meta, undefined).

nl_of(Filter, #st{sub_flags = Flags}) ->
    nl_flag(real_filter(Filter), Flags).

nl_flag(Filter, Flags) ->
    {NL, _} = maps:get(Filter, Flags, {0, 0}),
    NL.

push_wanted(Refs, Msg, #st{client_id = ClientId, sub_flags = Flags,
                           sub_refs = RefMap} = D) ->
    case publisher_of(Msg) =:= ClientId of
        false ->
            true;
        true ->
            %% Only this connection's own publishes can be No-Local-suppressed.
            case [nl_of(F, D) || F <- [maps:get(Ref, RefMap, undefined)
                                       || Ref <- Refs],
                                 is_binary(F)] of
                [] ->
                    %% No ref mapped yet (before the first pull refreshes the
                    %% map): a matching No Local filter is taken to be the
                    %% push's cause.
                    [] =:= [F || {F, {NL, _}} <- maps:to_list(Flags),
                                 NL =:= 1,
                                 mqtt_filter:matches(
                                   Msg#broker_message.destination, F)];
                NLs ->
                    %% Exact: the push is wanted iff at least one causing
                    %% subscription did not suppress it.
                    lists:member(0, NLs)
            end
    end.

%% S2.5 (ADR-017 §17.2): properties travel in `proto_meta', so an outbound
%% PUBLISH rebuilds them from there. A 3.1.1 connection ignores the record
%% field entirely (`encode/2,4' never reads it), which is why this can be
%% unconditional. Message Expiry is recomputed from the absolute deadline:
%% what the receiver gets is the remaining lifetime, not the original one.
publish_props(#broker_message{proto_meta = Meta, headers = Headers,
                              expires_at = Expires}) ->
    Props0 = lists:foldl(
               fun({Key, Prop}, Acc) ->
                       case maps:find(Key, Meta) of
                           {ok, V} -> Acc#{Prop => V};
                           error -> Acc
                       end
               end, #{},
               [{mqtt_user_properties, user_properties},
                {mqtt_payload_format, payload_format_indicator},
                {mqtt_content_type, content_type},
                {mqtt_response_topic, response_topic},
                {mqtt_correlation_data, correlation_data}]),
    Props = add_trace_headers(Props0, Headers),
    case Expires of
        At when is_integer(At) ->
            Remaining = max(0, (At - erlang:system_time(millisecond)) div 1000),
            Props#{message_expiry_interval => Remaining};
        _ ->
            Props
    end.

%% Reverse of take_trace_properties/1: the validated (and possibly
%% normalised) trace keys go back onto the v5 user-property list on delivery.
add_trace_headers(Props, Headers) when is_map(Headers) ->
    Pairs0 = maps:get(user_properties, Props, []),
    Pairs = case is_list(Pairs0) of true -> Pairs0; false -> [] end,
    Extra = [{K, V} || K <- [<<"traceparent">>, <<"tracestate">>],
                       {ok, V} <- [maps:find(K, Headers)]],
    case Extra of
        [] -> Props;
        _ -> Props#{user_properties => Pairs ++ Extra}
    end.

%% S2.5 direct builds. 3.1.1 keeps the historical two-byte PUBACK / three-byte
%% SUBACK; v5 appends the reason code + zero properties so the client's v5
%% parser sees the shape it expects.
%% MQ-07 (spec §3.1): the four static capability bits a v5 CONNACK advertises.
%% They are unconditionally true of this broker, so advertising them costs
%% nothing and lets a compliant client stop asking. Gated on a config switch so
%% an operator can retreat to "silent" without a code change. Advertised only on
%% a successful connect (RC = 0): a refused client never subscribes, so the bits
%% are pointless on a refusal and would perturb the existing refusal wire shape.
%% 3.1.1 never reaches here (vsn/1 = 4), so its CONNACK bytes are untouched.
connack_capability_props(0, #st{proto_level = 5} = D) ->
    case opt(mqtt_connack_props_v5, true, D) of
        true ->
            %% No Maximum QoS here. §3.2.2.3.4 only permits a byte of 0 or 1 and
            %% makes any other value a Protocol Error; an absent maximum already
            %% means QoS 2 (MQTT-3.2.2-9), so supporting QoS 2 is advertised by
            %% omission. The four `available' bits below are 0/1 with a default
            %% of 1, so spelling out 1 is legal (just explicit).
            #{retain_available => 1,
              wildcard_subscription_available => 1,
              subscription_identifier_available => 1,
              shared_subscription_available => 1};
        _ -> #{}
    end;
connack_capability_props(_, _) -> #{}.

connack_bin(SP, RC, D) ->
    %% MQ-04 (§3.1.2.11.5 / §3.3.2.3.4): a v5 CONNACK carries Topic Alias Maximum
    %% (property 0x22) when the broker honours inbound aliases (> 0). 0 means the
    %% feature is off, so the property is absent and a client that uses an alias
    %% -- even one in range -- gets 0x94 (handle_publish).
    %% MQ-07: the four static capability bits ride the same CONNACK on RC = 0.
    AliasProps = case vsn(D) of
                     5 when RC =:= 0, D#st.topic_alias_max > 0 ->
                         #{topic_alias_maximum => D#st.topic_alias_max};
                     _ ->
                         #{}
                 end,
    %% MQ-06 (§3.1.2.7.6): a v5 CONNECT that sets request_response_information=1
    %% gets the broker's assigned Response Information back, so it can build a
    %% response_topic = RI ++ correlation_data. Only on a successful connect
    %% (RC = 0, like the capability bits) and only when both the client asked and
    %% the broker has a value configured; otherwise absent (zero regression).
    ResponseInfoProps =
        case vsn(D) of
            5 when RC =:= 0,
                  D#st.response_info_requested,
                  D#st.response_information =/= undefined ->
                #{response_information => D#st.response_information};
            _ ->
                #{}
        end,
    Props = maps:merge(maps:merge(connack_capability_props(RC, D),
                                  AliasProps),
                        ResponseInfoProps),
    %% MQ-16 (§2.4.2.3): the CONNACK first byte is the "Topic Name Compression
    %% Response" in 3.1, a Reserved value that is not used -- Session Present is
    %% a 3.1.1-only concept. A 3.1 client never sees bit 0 set, so pin it to 0
    %% even for a resumed persistent session (which 3.1 cannot observe).
    SP1 = case D#st.proto_level of
              3 -> 0;
              _ -> SP
          end,
    enc(#connack{session_present = SP1, return_code = RC, props = Props}, D).

suback_bin(Pid, Codes, D) ->
    enc(#suback{packet_id = Pid, return_codes = Codes}, D).

unsuback_bin(Pid, N, D) ->
    Codes = case vsn(D) of
                5 -> lists:duplicate(N, 0);
                _ -> []
            end,
    enc(#unsuback{packet_id = Pid, reason_codes = Codes}, D).

%% `ack/4' refuses unknown/dead subscriptions idempotently, and answers `ok' for
%% an ack whose consumer does not hold the offset (ADR-019 §19.2), so this is safe
%% after an UNSUBSCRIBE or a rebalance raced us.
ack_skip(Ref, P, O, Consumer) ->
    _ = try broker_subscription:ack(Ref, P, O, Consumer) catch _:_ -> ok end,
    ok.

%%%_* In-flight snapshot (R7 blob) ---------------------------------------------

maybe_snapshot(#st{inflight_dirty = true, snapshot_ref = undefined} = D) ->
    Ref = make_ref(),
    _ = erlang:send_after(opt(inflight_snapshot_ms, 20, D), self(), {snapshot_t, Ref}),
    D#st{snapshot_ref = Ref};
maybe_snapshot(D) ->
    D.

snapshotted(#st{client_id = ClientId} = D) ->
    _ = try broker_subscription:inflight(ClientId, blob(D)) catch _:_ -> ok end,
    D#st{inflight_dirty = false}.

%% The conn's memory is the authority; this layer stores it without inspecting
%% it (R7). Recovery may be stale, which means duplicates -- and MQTT 3.1.1 §4.1
%% already allows that.
%%
%% Shape is `vsn 2' (ADR-018 §18.3 R3): `pending' carries both QoS 1 and QoS 2
%% entries with `qos' as the companion map, `released' marks the entries that
%% already saw PUBREC (resume with PUBREL, not a re-PUBLISH), and `received'
%% covers the inbound direction. Retained replays are filtered out: they have no
%% {Partition, Offset} to resume from and the client re-subscribes to get them,
%% so persisting them would only strand window slots.
blob(D) ->
    Positional = [{Pid, Entry}
                  || {Pid, Entry} <- maps:to_list(D#st.pending),
                     is_position_entry(Entry)],
    Pids = [Pid || {Pid, _} <- Positional],
    %% vsn 3: MQ-04 deliberately did NOT bump this. §3.3.2.3.4 forbids carrying
    %% Topic Alias mappings across Network Connections, so `alias_in' is
    %% connection-lifetime state and stays in memory only -- a reconnect (even a
    %% clean=0 one) starts with empty alias maps, which is a fresh connection by
    %% definition. `alias_out' is likewise never persisted.
    #{vsn => 3,
      next_pid => D#st.next_pid,
      pending => Positional,
      qos => maps:with(Pids, D#st.pending_qos),
      released => maps:with(Pids, D#st.released),
      received => D#st.received,
      %% §3.8.4 (MQTT-3.8.4-3): a session keeps its Subscription Identifiers
      %% and §3.8.3.1 options across reconnects, so they ride the blob too.
      subs => subs_blob(D)}.

subs_blob(#st{sub_ids = Ids, sub_flags = Flags}) ->
    [{F, Id, NL, Rap}
     || {F, Id} <- maps:to_list(Ids),
        {NL, Rap} <- [maps:get(F, Flags, {0, 0})]].

%% v5 only, and only for a positive interval: 3.1.1 and session-expiry 0 keep
%% the historical "no key means no deadline" shape (0 in v5 already tore the
%% session down at detach, so there is no blob to stamp).
session_expiring(#st{proto_level = 5, session_expiry = S})
  when is_integer(S), S > 0 ->
    true;
session_expiring(_) ->
    false.

blob_with_expiry(D) ->
    Base = blob(D),
    case session_expiring(D) of
        true ->
            Base#{session_expires_at =>
                      erlang:system_time(millisecond) + D#st.session_expiry * 1000};
        false ->
            Base
    end.

is_position_entry({_Refs, {P, O}}) -> is_integer(P) andalso is_integer(O);
is_position_entry(_) -> false.

%%%_* Outbound frames ----------------------------------------------------------

%% S2.5 (ADR-017): the wire version is a property of the connection, decided
%% once by CONNECT. Before that point nothing is sent except a refusal, which
%% carries its own literal bytes.
vsn(#st{proto_level = 5}) -> 5;
%% MQ-16: MQTT 3.1 encodes outbound frames identically to 3.1.1.
vsn(#st{proto_level = 3}) -> 4;
vsn(_) -> 4.

enc(Frame, D) ->
    mqtt_frame:encode(Frame, vsn(D)).

%% A frame built for the peer. `enc/2' is the only path out of a v5 session;
%% the 3.1.1 bytes it produces are identical to `encode/1'.
send_frame(Bin, #st{socket = Sock} = D) ->
    case outbound_size_ok(Bin, D) of
        false ->
            %% S2.5 (ADR-017 §17.3): the peer's CONNECT Maximum Packet Size is
            %% a hard bound. A PUBLISH that cannot fit is dropped (the pending
            %% entry stays, so the redelivery path still owns it) rather than
            %% sent and rejected by the client.
            broker_metrics:inc(mqtt_publish_dropped_oversize),
            D;
        true ->
            try (D#st.transport):send(Sock, Bin) of
                ok ->
                    broker_metrics:inc(bytes_out, byte_size(Bin)),
                    D;
                Other ->
                    %% A dead socket shows up as {tcp_closed, _} shortly; a failed
                    %% send is not a protocol error, and S1 has no backpressure to
                    %% fail.
                    log(warning, "send failed ~p", [Other]),
                    D
            catch
                Class:Reason ->
                    log(warning, "send raised ~p:~p", [Class, Reason]),
                    D
            end
    end.

%% Only PUBLISH is bounded by the CONNECT property: control packets have their
%% own small fixed shapes, and refusing a CONNACK because a 1-byte packet does
%% not fit a 0-byte cap would make the cap unusable.
inbound_size_ok(Size, D) ->
    case opt(mqtt_max_packet_size, 0, D) of
        Limit when is_integer(Limit), Limit > 0 -> Size =< Limit;
        _ -> true
    end.

outbound_size_ok(<<3:4, _:4, _/binary>> = Bin, #st{max_packet_size = Limit})
  when is_integer(Limit), Limit > 0 ->
    byte_size(Bin) =< Limit;
outbound_size_ok(_Bin, _D) ->
    true.

%% connections_current is a gauge tracking a live count, so it needs the atomic
%% read-modify-write of gauge_add/2; the shared helper also maintains the peak
%% the same way for every protocol frontend (S12-B, ADR-032 D7).
count_connection(D) ->
    D#st{counted = broker_metrics:connection_opened()}.

uncount_connection(#st{counted = Counted} = D) ->
    ok = broker_metrics:connection_closed(Counted),
    D#st{counted = false}.

refuse(Code, D) ->
    RC = refuse_code(Code, D),
    {stop, normal, send_frame(connack_bin(0, RC, D), D)}.

%% §4.13: a protocol error on an established session answers with DISCONNECT
%% carrying the reason code, then the network connection closes. The caller
%% gets the `{stop, ...}' tuple so the same expression shape as `refuse/2'
%% works inside event handlers.
protocol_error(RC, What, D) ->
    broker_metrics:inc(protocol_errors),
    log(warning, "mqtt protocol error 0x~2.16.0B: ~ts", [RC, What]),
    {stop, normal, send_frame(enc(#disconnect{reason_code = RC}, D), D)}.

%% S2.5 (ADR-017): 3.1.1 return codes and v5 reason codes are different tables
%% for the same refusal. Mapping on the way out keeps every caller on the
%% 3.1.1 numbering it already used.
refuse_code(Code, #st{proto_level = 5}) -> v5_refuse(Code);
refuse_code(Code, _) -> Code.

%% Only the codes this build can actually refuse with are listed: dialyzer
%% proves the caller set is exactly 1|2|3|4, so a wider table would be dead code
%% that never runs when a new refusal is added. Add the clause at the same time
%% as the new `refuse/2' call. The enhanced-auth refusal (MQ-05) is already a v5
%% reason code, so it maps to itself.
v5_refuse(1) -> 16#84;   %% Unsupported Protocol Version
v5_refuse(2) -> 16#85;   %% Client Identifier not valid
v5_refuse(3) -> 16#89;   %% Server busy (S12-B: node-level admission gate)
v5_refuse(4) -> 16#86;   %% Bad User Name or Password
v5_refuse(16#86) -> 16#86.   %% Bad User Name or Password (MQ-05: already v5-native)

%% The keepalive deadline measures the PEER's silence (§3.1.2.10: the server's
%% timeout is 1.5x the negotiated keepalive), so only bytes from the socket
%% restart it. gen_statem's own `state_timeout' cannot express that: it is
%% canceled by ANY received event, which would let this process's own timers --
%% the poll sentinel, a scheduled round, a snapshot tick -- keep a dead peer
%% connected forever. An explicit send_after with a {Ref, TRef} pair is the
%% shape that restarts on traffic and on nothing else.
ka_arm(connected, #st{keepalive_ms = KA} = D) when KA > 0 ->
    _ = case D#st.ka_ref of
            undefined -> ok;
            {_OldRef, TRef} -> erlang:cancel_timer(TRef)
        end,
    Ref = make_ref(),
    D#st{ka_ref = {Ref, erlang:send_after(KA * 3 div 2, self(), {ka_t, Ref})}};
ka_arm(_StateName, D) ->
    D.

%%%_* Terminate ----------------------------------------------------------------

%% Reason `takeover' is the one that must not write the blob: the new connection
%% is attaching and its view of the in-flight set wins. A session that asked for
%% clean_session has nothing to keep (detach/2 tears it down, K10 guard
%% included), so its blob write is skipped as well.
%%
%% Will (ADR-018 §18.1): published on every abnormal ending -- TCP death,
%% keepalive timeout, protocol error, internal failure -- and NOT on
%% `mqtt_disconnect' (the client said goodbye), `shutdown' (the broker is
%% stopping; its queue workers may already be gone, and a Will storm during a
%% restart is not useful) or `takeover' (§3.1.2.5: a new Network Connection for
%% this ClientID cancels the Will instead of firing it). It runs BEFORE detach
%% so a subscriber observing the Will still sees this session as the owner of
%% the client id.
terminate(Reason, _StateName, #st{partitions = Ps} = D) ->
    %% MQ-17 #10: drop this session from the revocation index on every ending,
    %% not just the eviction path. `unregister_session/2' is total, so the
    %% pre-auth refusal paths (`principal = undefined') are a safe no-op.
    _ = broker_revocation:unregister_session(D#st.principal, self()),
    _ = report_gauge(conn_mailbox_len, -D#st.reported_mailbox),
    _ = report_gauge(conn_inflight, -D#st.reported_inflight),
    _ = uncount_connection(D),
    %% S12-B (ADR-032 D7): the slot goes back on every ending, including the
    %% refusal paths that took one and then failed to attach -- otherwise a
    %% crashing CONNECT would leak capacity until the node restarted.
    ok = broker_admission:release(D#st.admission),
    publish_will(Reason, D),
    Persisting = D#st.persist andalso Reason =/= takeover,
    %% S2.5 (ADR-017): a v5 session's expiry deadline starts at disconnect, so
    %% it is stamped into the final blob here. A periodic snapshot (taken while
    %% the connection is alive) deliberately leaves it absent -- a live session
    %% must never look expired to the next CONNECT.
    WriteBlob = Persisting andalso
                (D#st.inflight_dirty =:= true orelse session_expiring(D)),
    case WriteBlob of
        true ->
            _ = try
                broker_subscription:inflight(D#st.client_id,
                blob_with_expiry(D))
            catch
                _:_ -> ok
            end,
            ok;
        false ->
            ok
    end,
    lists:foreach(fun(P) -> _ = try broker_queue:unsubscribe(P, self()) catch _:_ -> ok end end, Ps),
    if
        D#st.attached ->
            _ = try broker_subscription:detach(D#st.client_id, self()) catch _:_ -> ok end,
            ok;
        true ->
            ok
    end,
    _ = D#st.socket =/= undefined
        andalso (try (D#st.transport):close(D#st.socket) catch _:_ -> ok end),
    %% Plan 2 §6: 配对拆除 maybe_monitor_owner/3 装的 owner monitor（纯防御性/文档性，
    %% VM 本会清理；显式 demonitor 让 install/uninstall 成对可见）。
    demonitor_owner(D#st.owner_node),
    ok.

%% Plan 2 §6: owner_node 是真实远端节点时拆除 monitor。undefined / node()（本机
%% owner，本就未 monitor）为 no-op。crash-tolerant：进程退出时任何 BIF 都不该失败。
demonitor_owner(undefined) -> ok;
demonitor_owner(Node) when Node =:= node() -> ok;
demonitor_owner(Node) when is_atom(Node) ->
    _ = try erlang:monitor_node(Node, false) catch _:_ -> ok end,
    ok;
demonitor_owner(_) -> ok.

publish_will(mqtt_disconnect, _D) ->
    ok;
publish_will(shutdown, _D) ->
    ok;
%% §3.1.2.5 / §3.1.3.2.2: a new Network Connection for the same ClientID is
%% exactly the event that MUST NOT publish the Will -- it cancels it (the new
%% connection also cancels a delayed will at CONNECT).
publish_will(takeover, _D) ->
    ok;
publish_will(_Reason, #st{will = undefined}) ->
    ok;
publish_will(Reason, #st{will = Will, tenant_id = Tenant,
                         principal = Principal, client_id = ClientId} = D) ->
    %% §3.1.3.2.2: the Will Delay Interval. A session that ends at disconnect
    %% (Session Expiry 0 / 3.1.1 clean session) publishes immediately -- the
    %% session is over, which fires the Will now regardless of the delay. A
    %% persistent session waits min(delay, session expiry) in
    %% `mqtt_will_server', which the next CONNECT for this ClientID cancels.
    DelayS = case D#st.persist of
                 true -> min(will_delay(Will), D#st.session_expiry);
                 false -> 0
             end,
    case DelayS of
        S when is_integer(S), S > 0 ->
            _ = try
                mqtt_will_server:schedule(ClientId, Will, S * 1000,
                Tenant, Principal,
                D#st.will_gen)
            catch
                _:_ -> ok
            end,
            log(warning, "will delayed ~ps (reason=~p, client_id=~p)",
                [S, Reason, ClientId]),
            ok;
        _ ->
            %% Everything about publishing a Will can fail (the queue may be
            %% down, the retain app may be restarting). A dying process must
            %% not log a crash on top of the reason it is dying, so the
            %% failure is contained here.
            _ = try mqtt_will:publish(Will, Tenant, Principal) catch _:_ -> ok end,
            log(warning, "will published (reason=~p, client_id=~p)",
                [Reason, ClientId]),
            ok
    end.

will_delay(#{delay := S}) when is_integer(S), S > 0 -> S;
will_delay(_) -> 0.

code_change(_OldVsn, StateName, StateData, _Extra) ->
    {ok, StateName, StateData}.

%%%_* Helpers ------------------------------------------------------------------

%% A listener's per-listener map (T12's `ProtoOpts', the L20 seam) wins over
%% the app env; a connection started without one (the T9 test helper) gets the
%% app env, so both paths read the same knobs through one function.
opt(Key, Default, #st{opts = Opts}) when is_map(Opts) ->
    maps:get(Key, Opts, application:get_env(broker_proto_mqtt, Key, Default));
opt(Key, Default, _D) ->
    application:get_env(broker_proto_mqtt, Key, Default).

%% The levels are `logger' names, not `error_logger' aliases: logger:log(warn,
%% ...) is a function_clause in `logger_config:less_or_equal_level/2', and since
%% this is the only module in the broker that logs, that crash would look like a
%% protocol bug.
log(Level, Fmt, Args) ->
    logger:log(Level, "mqtt_conn: " ++ Fmt, Args).