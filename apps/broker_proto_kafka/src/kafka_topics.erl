%% @doc Durable registry of Kafka topics (K-11 increment 2).
%%
%% A Kafka topic in this broker is just a destination (`kafka/<name>') that the
%% routing layer already accepts -- there is no separate physical storage, and a
%% topic can be produced to and consumed from without ever being "created". The
%% registry exists only so the Admin surface has something honest to answer
%% about: `CreateTopics' registers a name, `DeleteTopics' unregisters it, and
%% `AlterConfigs' can override `retention.ms' per topic.
%%
%% It is deliberately Kafka-local (like `kafka_topic_index'): `broker_storage'',
%% whose behavior is frozen by ADR-011 §11.1, needs no storage callback here --
%% the registry is a small map rewritten atomically on every change.
%%
%% Durability follows the `kafka_topic_index' precedent: one term file at
%% `<data_dir>/kafka_topics/state', written (tmp + fsync + rename + dir fsync)
%% **before** the ETS change, so a crash loses nothing a restart could not
%% recover. `wal_gc' never scans this directory.
-module(kafka_topics).

-behaviour(gen_server).

-export([start_link/1]).
-export([list/0, lookup/1, register/2, delete/1, set_retention/2,
         retention_ms/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-define(CALL_TIMEOUT, 30000).
-define(TOPICS, kafka_topics_entries).
-define(STATE_VERSION, 1).

%% A Kafka topic name is 1..249 bytes with no whitespace or control characters
%% (KIP-329). The routing layer itself accepts anything, but Admin answers the
%% protocol's own rule so a client cannot register a name it could not have
%% created against real Kafka.
-define(MAX_NAME_BYTES, 249).

-record(entry, {name :: binary(),
                topic_id :: binary(),
                retention_ms :: pos_integer() | undefined,
                created_at :: integer()}).

-type name() :: binary().
-type entry() :: #{name := name(),
                   topic_id := binary(),
                   retention_ms := pos_integer() | undefined,
                   created_at := integer()}.

-spec start_link(proplists:proplist() | map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) when is_list(Opts) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [Opts], []);
start_link(Opts) when is_map(Opts) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [Opts], []).

%%%_* API ----------------------------------------------------------------

-spec list() -> [entry()].
list() ->
    case call(list) of
        {error, _} -> [];              % registry not running -> no topics
        Entries -> Entries
    end.

%% @doc One entry, or `error' when the name is not registered.
-spec lookup(name()) -> {ok, entry()} | error.
lookup(Name) ->
    case call({lookup, Name}) of
        {error, _} -> error;
        Reply -> Reply
    end.

%% @doc Register a topic. `Opts' may carry `retention_ms' (a positive integer,
%% `undefined' for "no per-topic override"). Returns the generated `topic_id', or
%% `{error, exists}' for a name that is already registered. A bad name is
%% `{error, invalid_name}'.
-spec register(name(), map()) -> {ok, binary()} | {error, exists | invalid_name | term()}.
register(Name, Opts) ->
    call({register, Name, Opts}).

%% @doc Unregister a topic. Idempotent: an unknown name is `ok', because
%% DeleteTopics is documented to succeed for a name that was never registered --
%% from that client's point of view it was never distinguishable.
-spec delete(name()) -> ok.
delete(Name) ->
    case call({delete, Name}) of
        {error, _} -> ok;
        Reply -> Reply
    end.

%% @doc Set (or clear, with `undefined') the per-topic retention override. An
%% unknown topic is `{error, not_found}': unlike `delete/1', there is no honest
%% idempotent reading of "configure something that is not there".
-spec set_retention(name(), pos_integer() | undefined) ->
          ok | {error, not_found | invalid_value | term()}.
set_retention(Name, Ms) ->
    call({set_retention, Name, Ms}).

%% @doc The effective per-topic retention override, or `undefined' when the
%% registry has no opinion (the caller falls back to the app env). Used by
%% `kafka_retention' and `kafka_conn'. A registry that is not running is
%% reported as "no opinion" so the sweep falls back to the global policy.
-spec retention_ms(name()) -> pos_integer() | undefined.
retention_ms(Name) ->
    case call({retention_ms, Name}) of
        {error, _} -> undefined;
        Reply -> Reply
    end.

%%%_* gen_server ---------------------------------------------------------

-record(st, {path :: file:name_all() | undefined}).

init([Opts]) ->
    Path = case Opts of
               #{state_path := P} ->
                   P;
               Opts when is_map(Opts) ->
                   default_state_path();
               Opts when is_list(Opts) ->
                   case lists:keyfind(state_path, 1, Opts) of
                       {state_path, P} -> P;
                       false -> default_state_path()
                   end
           end,
    process_flag(trap_exit, true),
    _ = ets:new(?TOPICS, [named_table, public, set,
                          {read_concurrency, true}, {keypos, #entry.name}]),
    case load_state(Path) of
        ok ->
            {ok, #st{path = Path}};
        {error, Reason} ->
            %% A registry that silently forgets its topics would let
            %% `CreateTopics' resurrect them and `DeleteTopics' report a
            %% deletion that did not happen; boot fails instead.
            {stop, {kafka_topics_state_unreadable, Path, Reason}}
    end.

handle_call(list, _From, St) ->
    {reply, [to_map(E) || E <- ets:tab2list(?TOPICS)], St};
handle_call({lookup, Name}, _From, St) ->
    {reply, case ets:lookup(?TOPICS, Name) of
                [Entry] -> {ok, to_map(Entry)};
                [] -> error
            end, St};
handle_call({register, Name, Opts}, _From, St) ->
    {Reply, St1} = do_register(Name, Opts, St),
    {reply, Reply, St1};
handle_call({delete, Name}, _From, St) ->
    {Reply, St1} = do_delete(Name, St),
    {reply, Reply, St1};
handle_call({set_retention, Name, Ms}, _From, St) ->
    {Reply, St1} = do_set_retention(Name, Ms, St),
    {reply, Reply, St1};
handle_call({retention_ms, Name}, _From, St) ->
    Reply = case ets:lookup(?TOPICS, Name) of
                [#entry{retention_ms = Ms}] -> Ms;
                [] -> undefined
            end,
    {reply, Reply, St};
handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info(_Info, St) ->
    {noreply, St}.

terminate(_Reason, _St) ->
    ok.

code_change(_Old, St, _Extra) ->
    {ok, St}.

%%%_* Internals ---------------------------------------------------------

to_map(#entry{name = Name, topic_id = Id, retention_ms = Ms,
              created_at = At}) ->
    #{name => Name, topic_id => Id, retention_ms => Ms, created_at => At}.

call(Request) ->
    case whereis(?MODULE) of
        undefined ->
            %% The registry is optional like the index: a node started without
            %% the Kafka app simply has no topics. Callers must treat the
            %% failure as "unknown" rather than crash.
            {error, not_running};
        Pid ->
            try gen_server:call(Pid, Request, ?CALL_TIMEOUT)
            catch
                exit:_ -> {error, not_running}
            end
    end.

do_register(Name, Opts, St) ->
    case valid_name(Name) of
        false ->
            {{error, invalid_name}, St};
        true ->
            case ets:lookup(?TOPICS, Name) of
                [_] ->
                    {{error, exists}, St};
                [] ->
                    Ms = maps:get(retention_ms, Opts, undefined),
                    case valid_ms(Ms) of
                        false ->
                            {{error, invalid_value}, St};
                        true ->
                            Entry = #entry{name = Name,
                                           topic_id = crypto:strong_rand_bytes(16),
                                           retention_ms = Ms,
                                           created_at =
                                               erlang:system_time(millisecond)},
                            %% File first: the file is the only record of a
                            %% registration, losing it makes the topic look
                            %% never-created after a restart.
                            case persist(St, all_entries([Entry])) of
                                ok ->
                                    true = ets:insert(?TOPICS, Entry),
                                    {{ok, Entry#entry.topic_id}, St};
                                {error, _} = Error ->
                                    {Error, St}
                            end
                    end
            end
    end.

do_delete(Name, St) ->
    case ets:lookup(?TOPICS, Name) of
        [] ->
            %% Idempotent: "already gone" is not an error here.
            {ok, St};
        [_] ->
            Rest = lists:keydelete(Name, #entry.name, ets:tab2list(?TOPICS)),
            case persist(St, all_entries(Rest)) of
                ok ->
                    true = ets:delete(?TOPICS, Name),
                    {ok, St};
                {error, _} = Error ->
                    {Error, St}
            end
    end.

do_set_retention(Name, Ms, St) ->
    case ets:lookup(?TOPICS, Name) of
        [] ->
            {{error, not_found}, St};
        [Entry] ->
            case valid_ms(Ms) of
                false ->
                    {{error, invalid_value}, St};
                true ->
                    Entry1 = Entry#entry{retention_ms = Ms},
                    Rest = lists:keydelete(Name, #entry.name,
                                           ets:tab2list(?TOPICS)),
                    case persist(St, all_entries(Rest ++ [Entry1])) of
                        ok ->
                            true = ets:insert(?TOPICS, Entry1),
                            {ok, St};
                        {error, _} = Error ->
                            {Error, St}
                    end
            end
    end.

all_entries(Entries) ->
    #{version => ?STATE_VERSION, topics => Entries}.

valid_name(<<>>) ->
    false;
valid_name(Name) when is_binary(Name), byte_size(Name) =< ?MAX_NAME_BYTES ->
    no_control_or_space(Name);
valid_name(_) ->
    false.

%% Kafka rejects whitespace and control characters in a topic name; the routing
%% layer would happily accept them, but a name no client could type into its own
%% config files is not a topic anyone can operate.
no_control_or_space(<<>>) ->
    true;
no_control_or_space(<<C, _/binary>>) when C =:= 32; C =< 31 ->
    false;
no_control_or_space(<<127, _/binary>>) ->
    false;
no_control_or_space(<<_, Rest/binary>>) ->
    no_control_or_space(Rest).

valid_ms(undefined) ->
    true;
valid_ms(Ms) when is_integer(Ms), Ms > 0 ->
    true;
valid_ms(_) ->
    false.

%%%_* Durable state -----------------------------------------------------

%% `<data_dir>/kafka_topics/state', beside the WAL `wal_gc' scans and the
%% index's own `<data_dir>/kafka_index'.
default_state_path() ->
    DataDir = application:get_env(broker_storage, data_dir, "data"),
    filename:join([DataDir, "kafka_topics", "state"]).

load_state(undefined) ->
    ok;
load_state(Path) ->
    case file:read_file(Path) of
        {error, enoent} ->
            ok;
        {ok, Bin} ->
            try
                case binary_to_term(Bin, [safe]) of
                    #{version := ?STATE_VERSION, topics := Topics}
                      when is_list(Topics) ->
                        ok = lists:foreach(
                               fun(E) -> true = ets:insert(?TOPICS, E) end,
                               Topics),
                        ok;
                    Other ->
                        {error, {unexpected_state, Other}}
                end
            catch
                Class:Reason ->
                    {error, {Class, Reason}}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

persist(St, Snapshot) ->
    case St#st.path of
        undefined ->
            %% The unit suite injects a pathless registry; keep it in memory.
            ok;
        Path ->
            atomic_write(Path, term_to_binary(Snapshot, [compressed]))
    end.

atomic_write(Path, Bin) ->
    Tmp = Path ++ ".tmp",
    case filelib:ensure_dir(Path) of
        ok ->
            case file:open(Tmp, [write, raw, binary]) of
                {ok, Fd} ->
                    Result = write_and_sync(Fd, Bin),
                    _ = file:close(Fd),
                    finish_write(Result, Tmp, Path);
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

write_and_sync(Fd, Bin) ->
    case file:write(Fd, Bin) of
        ok -> file:sync(Fd);
        {error, _} = Error -> Error
    end.

finish_write(ok, Tmp, Path) ->
    case file:rename(Tmp, Path) of
        ok ->
            sync_dir(filename:dirname(Path)),
            ok;
        {error, _} = Error ->
            _ = file:delete(Tmp),
            Error
    end;
finish_write({error, _} = Error, Tmp, _Path) ->
    _ = file:delete(Tmp),
    Error.

sync_dir(Dir) ->
    case file:open(Dir, [read, raw]) of
        {ok, Fd} ->
            _ = file:sync(Fd),
            _ = file:close(Fd),
            ok;
        {error, _} ->
            ok
    end.
