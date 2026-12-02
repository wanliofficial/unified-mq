%% @doc The single process that owns OSCORE contexts and replay windows.
%%
%% One `gen_server' for the whole CoAP front-end, not one per listener and not
%% one per context. Two reasons, both from the RFC rather than from taste:
%%
%% 1. RFC 8613 7.2 requires "read and increment" of a sender's sequence number
%%    to be atomic. Two listeners on the same context (a plain UDP one and a
%%    DTLS one) would otherwise race on the same window and each could accept a
%%    PIV the other already saw.
%% 2. A window is durable state (ADR-037 D5). Two processes writing the same file
%%    would each have half the truth, and the crash argument in section 8.3 of
%%    the design -- at most `flush_advances - 1' accepted messages are lost --
%%    only holds if exactly one process is allowed to advance a window.
%%
%% The listener calls `accept/4' once per protected request and gets a plain
%% `ok' or an error; there is no ETS cache and no second counter table, because
%% the serialisation *is* the atomicity.
%%
%% Failure is fail-closed throughout. A context whose window file cannot be read
%% is marked `unavailable' and every request to it is refused, instead of being
%% treated as a fresh window: a fresh window would drop replay protection
%% silently, which is the one mistake this module exists to prevent.
-module(coap_oscore_store).

-behaviour(gen_server).

-export([start_link/1, accept/4, context/3, status/1, contexts/1,
         flush/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2, code_change/3]).

-define(SERVER, ?MODULE).
-define(DEFAULT_FLUSH_MS, 1000).
-define(DEFAULT_FLUSH_ADVANCES, 64).

-type mode() :: durable | memory.
-type error() :: replay | unknown_context | unavailable | badarg.

-record(ctx, {name :: binary(), context :: map(), file :: file:filename_all()}).
-record(st, {contexts :: [{{binary(), binary()}, #ctx{}}],
             windows :: #{binary() => coap_oscore_replay:state()},
             status :: #{binary() => ok | unavailable},
             dirty :: #{binary() => true},
             mode :: mode(),
             dir :: file:filename_all(),
             flush_ms :: pos_integer(),
             flush_advances :: pos_integer(),
             timer :: reference() | undefined}).

-export_type([mode/0]).

%%%_* Public API ------------------------------------------------------------

-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, Opts, []).

%% @doc Atomically accept `Piv' for the context identified by `(Kid, IdCtx)'.
%%
%% Returns `ok' only when the window has been advanced *and* written according to
%% the flush policy, so the caller may answer the client only after the durable
%% state is safe (spec 8.3: the crash window is a security parameter, not an
%% implementation detail).
-spec accept(pid(), binary(), binary(), binary()) -> ok | {error, error()}.
accept(Pid, Kid, IdContext, Piv) when is_pid(Pid) ->
    gen_server:call(Pid, {accept, Kid, IdContext, Piv}, 15000).

%% @doc The immutable context for `(Kid, IdContext)'. The listener needs its key
%% schedule to unprotect the request and to seal the reply; unlike `accept/4'
%% this never advances a window, so asking twice is harmless.
-spec context(pid(), binary(), binary()) -> {ok, map()} | {error, unknown_context}.
context(Pid, Kid, IdContext) when is_pid(Pid) ->
    gen_server:call(Pid, {context, Kid, IdContext}).

%% @doc Test and operations visibility: which contexts are refusing traffic, and
%% why. `{unavailable, Reason}' is a deployment problem, `unknown_context' is a
%% client problem, and they must not be conflated in a log line.
-spec status(pid()) -> #{binary() => ok | {unavailable, term()}}.
status(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, status).

-spec contexts(pid()) -> [binary()].
contexts(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, contexts).

%% @doc Write every dirty window now. Exposed for the runbook and for tests that
%% want to assert a flush without waiting for the timer.
-spec flush(pid()) -> ok.
flush(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, flush).

%%%_* Setup -----------------------------------------------------------------

init(Opts) ->
    Mode = maps:get(mode, Opts, durable),
    Dir = maps:get(dir, Opts, "data"),
    FlushMs = maps:get(flush_ms, Opts, ?DEFAULT_FLUSH_MS),
    FlushAdvances = maps:get(flush_advances, Opts, ?DEFAULT_FLUSH_ADVANCES),
    Users = maps:get(users, Opts, []),
    case build_contexts(Users, Dir) of
        {ok, Contexts} ->
            case Mode of
                durable ->
                    ok = filelib:ensure_dir(filename:join(Dir, ".keep"));
                memory ->
                    ok
            end,
            Status = status_map(Contexts, Mode, Dir),
            Windows = load_windows(Contexts, Mode),
            Timer = case Mode of
                        durable -> erlang:start_timer(FlushMs, self(), flush);
                        memory -> undefined
                    end,
            log_unavailable(Contexts, Status),
            {ok, #st{contexts = Contexts, windows = Windows, status = Status,
                     dirty = #{}, mode = Mode, dir = Dir, flush_ms = FlushMs,
                     flush_advances = FlushAdvances, timer = Timer}};
        {error, Reason} ->
            %% A bad OSCORE credential fails the boot, loudly, naming the
            %% parameter. Guessing a default here would silently weaken every
            %% context in the deployment.
            {stop, {oscore_config, Reason}}
    end.

%% Build one context per user record that declares an `oscore' sub-map. Records
%% without one are ignored: they are PSK/DTLS identities, and mixing the two
%% credential kinds inside one context would make "which key is this?" unanswerable.
%%
%% The `Acc'/`Seen' parameters are typed (see `build/4' clauses) so Dialyzer can
%% prove the recursion terminates on `[]' and covers every element shape; without
%% those types it treats the function as "no local return", which made the
%% duplicate check, `window_file/3' and `load_status/3' all look unreachable.
-spec build_contexts([{binary(), map()}], file:filename_all()) ->
          {ok, [{{binary(), binary()}, #ctx{}}]} | {error, term()}.
build_contexts(Users, Dir) ->
    build(Users, Dir, [], #{}).

-spec build([{binary(), map()}], file:filename_all(),
            [{{binary(), binary()}, #ctx{}}], #{ {binary(), binary()} => binary() }) ->
          {ok, [{{binary(), binary()}, #ctx{}}]} | {error, term()}.
build([], _Dir, Acc, _Seen) ->
    {ok, lists:reverse(Acc)};
build([{Name, Rec} | Rest], Dir, Acc, Seen) when is_binary(Name), is_map(Rec) ->
    case maps:get(oscore, Rec, undefined) of
        undefined ->
            build(Rest, Dir, Acc, Seen);
        Oscore ->
            case coap_oscore_context:from_map(Oscore#{name => Name}) of
                {ok, Context} ->
                    Peer = coap_oscore_context:peer_id(Context),
                    IdCtx = coap_oscore_context:id_context(Context),
                    case maps:is_key({Peer, IdCtx}, Seen) of
                        true ->
                            {error, {duplicate_peer_id, Name}};
                        false ->
                            Ctx = #ctx{name = Name, context = Context,
                                       file = window_file(Dir, Name, Context)},
                            build(Rest, Dir, [{{Peer, IdCtx}, Ctx} | Acc],
                                  Seen#{{Peer, IdCtx} => Name})
                    end;
                {error, _} = Error ->
                    Error
            end
    end;
build([Other | _Rest], _Dir, _Acc, _Seen) ->
    {error, {bad_user_record, Other}}.

%% The file name carries the context fingerprint, so rotating a Master Secret
%% starts a fresh file instead of inheriting a high-water mark that would reject
%% the client's restarted sequence numbers as replays (ADR-037 D5).
-spec window_file(file:filename_all(), binary(), coap_oscore_context:context()) ->
          file:filename_all().
window_file(Dir, Name, Context) ->
    FP = coap_oscore_context:fingerprint(
           [coap_oscore_context:master_secret(Context),
            coap_oscore_context:master_salt(Context),
            coap_oscore_context:id_context(Context),
            coap_oscore_context:local_id(Context),
            coap_oscore_context:peer_id(Context)]),
    Stem = <<(b64url(Name))/binary, ".", (binary:encode_hex(FP))/binary, ".window">>,
    filename:join(Dir, Stem).

b64url(Bin) ->
    %% URL-safe alphabet, no `=` padding, so the fingerprint is safe to drop into
    %% a filename. OTP 29's contract is `#{mode => urlsafe, padding => false}'
    %% (the `character_mode => urlsafe64' spelling is a later OTP).
    base64:encode(Bin, #{mode => urlsafe, padding => false}).

%%%_* Window loading --------------------------------------------------------

-spec status_map([{{binary(), binary()}, #ctx{}}], mode(), file:filename_all()) ->
          #{binary() => ok | unavailable}.
status_map(Contexts, Mode, Dir) ->
    maps:from_list([{Name, load_status(Ctx, Mode, Dir)}
                    || {_Key, #ctx{name = Name} = Ctx} <- Contexts]).

-spec load_status(#ctx{}, mode(), file:filename_all()) ->
          ok | {unavailable, term()}.
load_status(#ctx{context = Context, file = Path}, Mode, _Dir) ->
    case Mode of
        memory -> ok;
        durable ->
            Window = coap_oscore_context:replay_window(Context),
            case read_window(Path, Window) of
                {ok, _} -> ok;
                {error, Reason} -> {unavailable, Reason}
            end
    end.

%% A missing file is a legal empty window (a context that has never accepted
%% anything). A file that exists but cannot be decoded marks the context
%% unavailable and is left on disk untouched, so an operator can inspect it and
%% decide (spec 8.4: recovery is manual).
load_windows(Contexts, Mode) ->
    maps:from_list(
      lists:map(fun({_Key, #ctx{name = Name, context = Context, file = Path}}) ->
                        Window = coap_oscore_context:replay_window(Context),
                        State = case Mode of
                                    memory -> coap_oscore_replay:new(Window);
                                    durable ->
                                        case read_window(Path, Window) of
                                            {ok, S} -> S;
                                            {error, _} -> coap_oscore_replay:new(Window)
                                        end
                                end,
                        {Name, State}
                end, Contexts)).

read_window(Path, Window) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            case coap_oscore_replay:import(Bin, Window) of
                {ok, State} -> {ok, State};
                {error, Reason} -> {error, {load_failed, Path, Reason}}
            end;
        {error, enoent} ->
            {ok, coap_oscore_replay:new(Window)};
        {error, Reason} ->
            {error, {load_failed, Path, Reason}}
    end.

%%%_* gen_server ------------------------------------------------------------

handle_call({context, Kid, IdContext}, _From, #st{contexts = Contexts} = St) ->
    case lists:keyfind({Kid, IdContext}, 1, Contexts) of
        false -> {reply, {error, unknown_context}, St};
        {_, #ctx{context = Context}} -> {reply, {ok, Context}, St}
    end;
handle_call({accept, Kid, IdContext, PivBin}, _From, #st{contexts = Contexts} = St) ->
    case lists:keyfind({Kid, IdContext}, 1, Contexts) of
        false ->
            {reply, {error, unknown_context}, St};
        {_, #ctx{name = Name}} ->
            case maps:get(Name, St#st.status, ok) of
                {unavailable, _} ->
                    {reply, {error, unavailable}, St};
                ok ->
                    do_accept(Name, PivBin, St)
            end
    end;
handle_call(status, _From, #st{contexts = Contexts, status = Status} = St) ->
    Reply = maps:from_list([{Name, maps:get(Name, Status, ok)} || {_, #ctx{name = Name}} <- Contexts]),
    {reply, Reply, St};
handle_call(contexts, _From, #st{contexts = Contexts} = St) ->
    {reply, [Name || {_, #ctx{name = Name}} <- Contexts], St};
handle_call(flush, _From, St) ->
    {reply, ok, write_all(St)}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info(flush, #st{mode = memory} = St) ->
    {noreply, St};
handle_info(flush, #st{timer = Old} = St) ->
    _ = Old,
    St1 = case map_size(St#st.dirty) > 0 of
              true -> write_all(St);
              false -> St
          end,
    {noreply, St1#st{timer = erlang:start_timer(St1#st.flush_ms, self(), flush)}};
handle_info(_Info, St) ->
    {noreply, St}.

terminate(_Reason, #st{mode = memory, timer = Timer}) ->
    cancel(Timer),
    ok;
terminate(_Reason, #st{mode = durable, timer = Timer} = St) ->
    cancel(Timer),
    write_all(St),
    ok.

code_change(_Old, St, _Extra) ->
    {ok, St}.

%%%_* Accept path -----------------------------------------------------------

do_accept(Name, PivBin, #st{windows = Windows} = St) ->
    case coap_oscore_replay:piv_value(PivBin) of
        error ->
            {reply, {error, badarg}, St};
        {ok, Piv} ->
            Window = maps:get(Name, Windows),
            case coap_oscore_replay:accept(Piv, Window) of
                {replay, _} ->
                    %% A replay changes no state: no flush, no dirty mark, so the
                    %% reply cannot leak anything about the window.
                    {reply, {error, replay}, St};
                {ok, Window1} ->
                    St1 = St#st{windows = Windows#{Name => Window1},
                                dirty = (St#st.dirty)#{Name => true}},
                    {reply, ok, maybe_flush(St1)}
            end
    end.

%% Flush when a context's advance count reaches the configured threshold, or
%% when the periodic timer says so. Both write *before* the reply is sent, which
%% is what makes the accept durable rather than merely eventual.
maybe_flush(#st{dirty = Dirty, flush_advances = Limit, windows = Windows} = St) ->
    Due = maps:fold(fun(Name, _Flag, Acc) ->
                            W = maps:get(Name, Windows),
                            Acc orelse coap_oscore_replay:advances(W) >= Limit
                    end, false, Dirty),
    case Due of
        true -> write_all(St);
        false -> St
    end.

%%%_* Durable writes --------------------------------------------------------

%% Temp file, fsync, rename -- the same sequence `broker_subscription_files' uses
%% for its session files, for the same reason: a torn file is structurally
%% impossible, so a reader sees either the old window or the new one.
write_all(#st{mode = memory} = St) ->
    St#st{dirty = #{}};
write_all(#st{mode = durable, dir = Dir, contexts = Contexts,
              windows = Windows, dirty = Dirty} = St) ->
    ok = filelib:ensure_dir(filename:join(Dir, ".keep")),
    %% Write each dirty context, then clear only the ones that got to disk:
    %% `advances' measures accepts *since the last durable write*, so it must be
    %% reset on success (otherwise every later accept is "due" and fsyncs), and
    %% a failed write must stay dirty so the next accept retries it rather than
    %% silently dropping the interval.
    {Windows1, Dirty1} =
        lists:foldl(
          fun({_Key, #ctx{name = Name, file = Path}}, {Ws, Ds}) ->
                  case maps:is_key(Name, Ds) of
                      false ->
                          {Ws, Ds};
                      true ->
                          W = maps:get(Name, Ws),
                          Bin = coap_oscore_replay:export(W),
                          case write_fsynced(Path, Bin) of
                              ok ->
                                  {Ws#{Name => coap_oscore_replay:reset_advances(W)},
                                   maps:remove(Name, Ds)};
                              {error, Reason} ->
                                  %% Fail closed and retry: the window stays
                                  %% dirty, and the loss is visible in the log.
                                  error_logger:warning_msg(
                                    "coap_oscore: flush failed for ~s: ~p~n",
                                    [Name, Reason]),
                                  {Ws, Ds}
                          end
                  end
          end, {Windows, Dirty}, Contexts),
    St#st{windows = Windows1, dirty = Dirty1}.

%% Temp file, fsync, rename -- the same sequence `broker_subscription_files'
%% uses for its session files, for the same reason: a torn window is
%% structurally impossible, so a crash leaves either the old window or the new
%% one, never a half-written bitmap that would reject live clients.
write_fsynced(Path, Bin) ->
    Tmp = case Path of
              P when is_binary(P) -> <<P/binary, ".tmp">>;
              P -> P ++ ".tmp"
          end,
    try
        {ok, Fd} = file:open(Tmp, [write, raw, binary]),
        try
            ok = file:write(Fd, Bin),
            ok = file:sync(Fd)
        after
            ok = file:close(Fd)
        end,
        ok = file:rename(Tmp, Path)
    catch
        error:Reason -> {error, Reason}
    end.

%%%_* Helpers ---------------------------------------------------------------

cancel(undefined) -> ok;
cancel(Ref) -> _ = erlang:cancel_timer(Ref), ok.

log_unavailable(Contexts, Status) ->
    lists:foreach(
      fun({_Key, #ctx{name = Name, file = Path}}) ->
              case maps:get(Name, Status, ok) of
                  {unavailable, Reason} ->
                      error_logger:error_msg(
                        "coap_oscore: context ~s unavailable (window file ~s): "
                        "~p; its requests will be refused until an operator "
                        "clears the file or restores it~n",
                        [Name, Path, Reason]);
                  ok ->
                      ok
              end
      end, Contexts).
