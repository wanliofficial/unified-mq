%% @doc Durable, node-local store for CoAP Observe relationships (S11-F Phase 1).
%%
%% One gen_server per node owning the `#{Key => Record}' map. Durable mode writes
%% the whole map with temp/fsync/rename -- the same sequence `coap_oscore_store'
%% and `broker_subscription_files' use -- so a crash leaves either the old map or
%% the new one, never a torn file. Persistence happens on every `put/3' in durable
%% mode, NOT only on terminate/2: a real crash (kill) never runs terminate, and
%% surviving that is the whole point.
%%
%% On boot the map is reloaded from disk; an unreadable file degrades to empty
%% (clients rebuild observations by re-registering) rather than failing the boot.
%%
%% `delete/2' removes an observation (deregister/expiry) and is durable like
%% `put/3', so a removed observation is not resurrected on reload. `put/3' and
%% `delete/2' return `{error,_}' when the write fails: the in-memory change is
%% still applied (the live observation keeps working) but it is NOT durable, and
%% the caller must treat it as unsaved.
%%
%% Phase 2 replaces the file backend with ra replication behind this same API.
-module(coap_observe_store).

-behaviour(gen_server).

-export([start_link/1, put/3, delete/2, lookup/2, all/1, flush/0, flush/1, stop/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2, code_change/3]).

-define(SERVER, ?MODULE).
-define(OBSERVES_FILE, "observes.ber").

-type server() :: pid() | atom().
-type mode() :: durable | memory.

-record(st, {dir :: file:filename_all(),
             mode :: mode(),
             file :: file:filename_all(),
             map = #{} :: map()}).

-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, Opts, []).

-spec put(server(), coap_observe_registry:key(),
          coap_observe_registry:observe_record()) -> ok | {error, term()}.
put(Server, Key, Rec) -> gen_server:call(Server, {put, Key, Rec}, 15000).

-spec delete(server(), coap_observe_registry:key()) -> ok | {error, term()}.
delete(Server, Key) -> gen_server:call(Server, {delete, Key}, 15000).

-spec lookup(server(), coap_observe_registry:key()) ->
          {ok, coap_observe_registry:observe_record()} | error.
lookup(Server, Key) -> gen_server:call(Server, {lookup, Key}).

-spec all(server()) -> map().
all(Server) -> gen_server:call(Server, all).

-spec flush() -> ok | {error, term()}.
flush() -> gen_server:call(?SERVER, flush, 15000).

-spec flush(server()) -> ok | {error, term()}.
flush(Server) -> gen_server:call(Server, flush, 15000).

-spec stop() -> ok.
stop() -> gen_server:stop(?SERVER).

init(Opts) ->
    Mode = maps:get(mode, Opts, memory),
    Dir = maps:get(dir, Opts, "data"),
    File = filename:join(Dir, ?OBSERVES_FILE),
    Map = load(File, Mode),
    {ok, #st{dir = Dir, mode = Mode, file = File, map = Map}}.

load(_File, memory) -> #{};
load(File, durable) ->
    %% Dir-creation failure is fail-closed: the operator asked for durability,
    %% silently running memory-only would be worse. Read/decode failure below
    %% degrades to empty (clients re-register) -- do not fail the boot for that.
    case filelib:ensure_dir(File) of
        ok ->
            case file:read_file(File) of
                {ok, Bin} -> decode(Bin, File);
                {error, enoent} -> #{};
                {error, Reason} ->
                    logger:warning("coap_observe_store: ~ts unreadable (~p); resetting empty",
                                   [File, Reason]),
                    #{}
            end;
        {error, Reason} ->
            logger:error("coap_observe_store: cannot create dir for ~ts: ~p", [File, Reason]),
            error({observe_store_dir, File, Reason})
    end.

%% Not binary_to_term/2 with [safe]: the file is broker-owned under data_dir and
%% written only by this module; [safe] would reject any atom not already loaded
%% and turn a recoverable state into a silent reset.
decode(Bin, File) ->
    try binary_to_term(Bin) of
        M when is_map(M) -> M;
        Other ->
            logger:warning("coap_observe_store: ~ts is not a map (~p); resetting empty",
                           [File, Other]),
            #{}
    catch _:Reason ->
        logger:warning("coap_observe_store: ~ts unreadable (~p); resetting empty",
                       [File, Reason]),
        #{}
    end.

handle_call({put, Key, Rec}, _From, #st{map = M} = St) ->
    St1 = St#st{map = M#{Key => Rec}},
    {Reply, St2} = persist(St1),
    {reply, Reply, St2};
handle_call({delete, Key}, _From, #st{map = M} = St) ->
    St1 = St#st{map = maps:remove(Key, M)},
    {Reply, St2} = persist(St1),
    {reply, Reply, St2};
handle_call({lookup, Key}, _From, #st{map = M} = St) ->
    {reply, maps:find(Key, M), St};
handle_call(all, _From, #st{map = M} = St) ->
    {reply, M, St};
handle_call(flush, _From, St) ->
    {Reply, St1} = persist(St),
    {reply, Reply, St1}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info(_Info, St) ->
    {noreply, St}.

terminate(_Reason, #st{mode = memory}) ->
    ok;
terminate(_Reason, St) ->
    _ = persist(St),
    ok.

code_change(_Old, St, _Extra) ->
    {ok, St}.

%% Memory mode is a no-op; durable mode fsyncs the whole map atomically.
persist(#st{mode = memory} = St) ->
    {ok, St};
persist(#st{mode = durable, file = File, map = M} = St) ->
    case write_fsynced(File, term_to_binary(M)) of
        ok -> {ok, St};
        {error, Reason} = E ->
            logger:warning(
              "coap_observe_store: persist failed for ~ts: ~p "
              "(in-memory state retained but NOT durable)", [File, Reason]),
            {E, St}
    end.

%% Temp file, fsync, rename -- the sequence coap_oscore_store uses, for the same
%% reason: a torn file is structurally impossible, so a reader sees either the
%% old map or the new one. This guarantees "old or new, never torn" but NOT
%% power-loss durability of the rename itself (no directory fsync) -- same
%% stance as broker_subscription_files and WAL §8.3.
write_fsynced(Path, Bin) ->
    Tmp = case Path of
              P when is_binary(P) -> <<P/binary, ".tmp">>;
              P -> P ++ ".tmp"
          end,
    case file:open(Tmp, [write, raw, binary]) of
        {ok, Fd} ->
            try
                case file:write(Fd, Bin) of
                    ok ->
                        case file:sync(Fd) of
                            ok -> file:rename(Tmp, Path);
                            {error, R} -> {error, {sync, R}}
                        end;
                    {error, R} ->
                        {error, {write, R}}
                end
            after
                _ = file:close(Fd)
            end;
        {error, R} ->
            {error, {open, Tmp, R}}
    end.
