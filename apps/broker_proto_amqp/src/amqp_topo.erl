%% @doc AMQP 0-9-1 topology (S5): exchanges, queues and bindings.
%%
%% The adapter keeps topology in ETS owned by this gen_server. v1 is
%% deliberately **transient**: exchanges/queues/bindings do not survive a
%% broker restart (documented in `docs/protocol-compatibility.md' §4.7).
%% Message bodies are still stored durably by `broker_queue' (fsync).
-module(amqp_topo).
-behaviour(gen_server).

-export([start_link/0, vhost_allowed/1, storage_queue/2, queue_name_allowed/2]).
-export([declare_exchange/3, declare_exchange/5, declare_exchange/7,
         delete_exchange/1, delete_exchange/2, delete_exchange/3,
         exchange_info/1, exchange_info/2,
         declare_queue/3, declare_queue/4, declare_queue/5, declare_queue/6,
         declare_queue/7, declare_queue_guarded/8, declare_queue_guarded/9,
         queue_info/1, queue_info/2, queue_operation/5, queue_operation/6,
         delete_queue/1, delete_queue/2, delete_queue/3, delete_queue/4,
         delete_queue_guarded/6, delete_queue_guarded/7,
         bind/4, bind/5, unbind/4, unbind/5,
         queues_for/2, queues_for/3, queues_for/4,
         register_consumer/7, register_consumer/8,
         unregister_consumer/3, unregister_connection/1,
         consumer_info/3, consumer_count/1, consumer_count/2,
         exchange_type/1, exchange_type/2, queue_exists/1, queue_exists/2,
         queue_tenant/1, queue_tenant/2, queue_names/0, queue_names/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-define(TAB, amqp_topo_tab).
-define(CONSUMERS, amqp_topo_consumers).
-define(DEFAULT_VHOST, <<"/">>).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

vhost_allowed(VHost) ->
    lists:member(VHost, application:get_env(broker_proto_amqp, vhosts,
                                            [?DEFAULT_VHOST])).

storage_queue(Queue, <<"/">>) ->
    Queue;
storage_queue(Queue, VHost) ->
    <<"vh/", (base64url(VHost))/binary, "/", (base64url(Queue))/binary>>.

queue_name_allowed(<<"vh/", _/binary>>, <<"/">>) ->
    false;
queue_name_allowed(_Queue, _VHost) ->
    true.

base64url(Bin) ->
    Encoded = base64:encode(Bin, #{padding => false}),
    << <<(base64url_byte(Byte))>> || <<Byte>> <= Encoded >>.

base64url_byte($/) -> $-;
base64url_byte($+) -> $_;
base64url_byte(Byte) -> Byte.

declare_exchange(Name, Type, Durable) ->
    declare_exchange(Name, Type, Durable, false, false).
declare_exchange(Name, Type, Durable, AutoDelete, Internal) ->
    declare_exchange(Name, Type, Durable, AutoDelete, Internal,
                     ?DEFAULT_VHOST).
declare_exchange(Name, Type, Durable, AutoDelete, Internal, VHost) ->
    declare_exchange(Name, Type, Durable, AutoDelete, Internal, VHost, undefined).
declare_exchange(Name, Type, Durable, AutoDelete, Internal, VHost, _Tenant) ->
    gen_server:call(?MODULE, {declare_exchange, Name, Type, Durable,
                              AutoDelete, Internal, VHost}).
delete_exchange(Name) ->
    delete_exchange(Name, false).
delete_exchange(Name, IfUnused) ->
    delete_exchange(Name, IfUnused, ?DEFAULT_VHOST).
delete_exchange(Name, IfUnused, VHost) ->
    gen_server:call(?MODULE, {delete_exchange, Name, IfUnused, VHost}).
exchange_info(Name) ->
    exchange_info(Name, ?DEFAULT_VHOST).
exchange_info(Name, VHost) ->
    gen_server:call(?MODULE, {exchange_info, Name, VHost}).
declare_queue(Name, Durable, Exclusive) ->
    declare_queue(Name, Durable, Exclusive, undefined).
declare_queue(Name, Durable, Exclusive, Tenant) ->
    declare_queue(Name, Durable, Exclusive, false, Tenant).
declare_queue(Name, Durable, Exclusive, AutoDelete, Tenant) ->
    declare_queue(Name, Durable, Exclusive, AutoDelete, Tenant, undefined).
declare_queue(Name, Durable, Exclusive, AutoDelete, Tenant, Owner) ->
    declare_queue(Name, Durable, Exclusive, AutoDelete, Tenant, Owner,
                  ?DEFAULT_VHOST).
declare_queue(Name, Durable, Exclusive, AutoDelete, Tenant, Owner, VHost) ->
    gen_server:call(?MODULE, {declare_queue, Name, Durable, Exclusive,
                              AutoDelete, Tenant, Owner, VHost}).
declare_queue_guarded(Name, Durable, Exclusive, AutoDelete, Tenant, Owner,
                      Passive, Backend) ->
    declare_queue_guarded(Name, Durable, Exclusive, AutoDelete, Tenant, Owner,
                          Passive, Backend, ?DEFAULT_VHOST).
declare_queue_guarded(Name, Durable, Exclusive, AutoDelete, Tenant, Owner,
                      Passive, Backend, VHost) ->
    gen_server:call(?MODULE, {declare_queue_guarded, Name, Durable, Exclusive,
                              AutoDelete, Tenant, Owner, Passive, Backend,
                              VHost}).
queue_info(Name) ->
    queue_info(Name, ?DEFAULT_VHOST).
queue_info(Name, VHost) ->
    gen_server:call(?MODULE, {queue_info, Name, VHost}).
queue_operation(Name, Tenant, Owner, Generation, Operation) ->
    queue_operation(Name, Tenant, Owner, Generation, Operation, ?DEFAULT_VHOST).
queue_operation(Name, Tenant, Owner, Generation, Operation, VHost) ->
    gen_server:call(?MODULE, {queue_operation, Name, Tenant, Owner,
                              Generation, Operation, VHost}).
delete_queue(Name) ->
    delete_queue(Name, undefined, false).
delete_queue(Name, Tenant) ->
    delete_queue(Name, Tenant, false).
delete_queue(Name, Tenant, IfUnused) ->
    delete_queue(Name, Tenant, IfUnused, ?DEFAULT_VHOST).
delete_queue(Name, Tenant, IfUnused, VHost) ->
    gen_server:call(?MODULE, {delete_queue, Name, Tenant, IfUnused, VHost}).
delete_queue_guarded(Name, Tenant, Owner, Generation, IfUnused, Delete) ->
    delete_queue_guarded(Name, Tenant, Owner, Generation, IfUnused, Delete,
                         ?DEFAULT_VHOST).
delete_queue_guarded(Name, Tenant, Owner, Generation, IfUnused, Delete, VHost) ->
    gen_server:call(?MODULE, {delete_queue_guarded, Name, Tenant, Owner,
                              Generation, IfUnused, Delete, VHost}).
bind(Exchange, Queue, RoutingKey, Args) ->
    bind(Exchange, Queue, RoutingKey, Args, ?DEFAULT_VHOST).
bind(Exchange, Queue, RoutingKey, Args, VHost) ->
    gen_server:call(?MODULE, {bind, Exchange, Queue, RoutingKey, Args, VHost}).
unbind(Exchange, Queue, RoutingKey, Args) ->
    unbind(Exchange, Queue, RoutingKey, Args, ?DEFAULT_VHOST).
unbind(Exchange, Queue, RoutingKey, Args, VHost) ->
    gen_server:call(?MODULE, {unbind, Exchange, Queue, RoutingKey, Args, VHost}).
queues_for(Exchange, RoutingKey) ->
    queues_for(Exchange, RoutingKey, #{}).
queues_for(Exchange, RoutingKey, Headers) ->
    queues_for(Exchange, RoutingKey, Headers, ?DEFAULT_VHOST).
queues_for(Exchange, RoutingKey, Headers, VHost) ->
    gen_server:call(?MODULE, {queues_for, Exchange, RoutingKey, Headers, VHost}).
register_consumer(Queue, Owner, Channel, Tag, Exclusive, Tenant, Registration) ->
    register_consumer(Queue, Owner, Channel, Tag, Exclusive, Tenant, Registration,
                      ?DEFAULT_VHOST).
register_consumer(Queue, Owner, Channel, Tag, Exclusive, Tenant, Registration,
                  VHost) ->
    gen_server:call(?MODULE, {register_consumer, Queue, Owner, Channel, Tag,
                              Exclusive, Tenant, Registration, VHost}).
unregister_consumer(Owner, Channel, Tag) ->
    gen_server:call(?MODULE, {unregister_consumer, Owner, Channel, Tag}).
unregister_connection(Owner) ->
    gen_server:call(?MODULE, {unregister_connection, Owner}).
consumer_info(Owner, Channel, Tag) ->
    gen_server:call(?MODULE, {consumer_info, Owner, Channel, Tag}).
consumer_count(Queue) ->
    consumer_count(Queue, ?DEFAULT_VHOST).
consumer_count(Queue, VHost) ->
    gen_server:call(?MODULE, {consumer_count, Queue, VHost}).
exchange_type(Name) ->
    exchange_type(Name, ?DEFAULT_VHOST).
exchange_type(Name, VHost) ->
    gen_server:call(?MODULE, {exchange_type, Name, VHost}).
queue_exists(Name) ->
    queue_exists(Name, ?DEFAULT_VHOST).
queue_exists(Name, VHost) ->
    gen_server:call(?MODULE, {queue_exists, Name, VHost}).
queue_tenant(Name) ->
    queue_tenant(Name, ?DEFAULT_VHOST).
queue_tenant(Name, VHost) ->
    gen_server:call(?MODULE, {queue_tenant, Name, VHost}).
queue_names() ->
    queue_names(?DEFAULT_VHOST).
queue_names(VHost) ->
    gen_server:call(?MODULE, {queue_names, VHost}).

%%%_* gen_server -----------------------------------------------------------

init([]) ->
    _ = ets:new(?TAB, [named_table, public, set, {read_concurrency, true}]),
    _ = ets:new(?CONSUMERS, [named_table, public, set, {read_concurrency, true}]),
    lists:foreach(
      fun(VHost) ->
              true = ets:insert(?TAB, {{exchange, VHost, <<>>},
                                     #{type => direct, durable => true,
                                       auto_delete => false, internal => false}})
      end, application:get_env(broker_proto_amqp, vhosts, [?DEFAULT_VHOST])),
    {ok, #{monitors => #{}}}.

handle_call({declare_exchange, Name, Type0, Durable, AutoDelete, Internal, VHost},
            _From, St) ->
    Type = normalize_type(Type0),
    case ets:lookup(?TAB, {exchange, VHost, Name}) of
        [{_, #{type := Existing}}] when Type =:= Existing ->
            Info = #{type => Type, durable => Durable,
                     auto_delete => AutoDelete, internal => Internal},
            case exchange_equivalent(VHost, Name, Info) of
                ok -> {reply, {ok, Existing}, St};
                {error, _} = Error -> {reply, Error, St}
            end;
        [{_, #{type := Existing}}] ->
            {reply, {error, {type_mismatch, Existing, Type}}, St};
        [] when Name =:= <<>> ->
            {reply, {error, invalid_default_exchange}, St};
        [] ->
            true = ets:insert(?TAB, {{exchange, VHost, Name},
                                     #{type => Type, durable => Durable,
                                       auto_delete => AutoDelete,
                                       internal => Internal}}),
            {reply, ok, St}
    end;
handle_call({delete_exchange, Name, IfUnused, VHost}, _From, St) ->
    case Name of
        <<>> ->
            {reply, {error, default_exchange}, St};
        _ ->
            case ets:member(?TAB, {exchange, VHost, Name}) of
                false ->
                    {reply, {error, no_exchange}, St};
                true ->
                    case IfUnused andalso exchange_in_use(VHost, Name) of
                        true -> {reply, {error, in_use}, St};
                        false ->
                            _ = ets:delete(?TAB, {exchange, VHost, Name}),
                            _ = [ets:delete(?TAB, K) || {{binding, V, E, _, _}, _} = K
                                                     <- ets:tab2list(?TAB),
                                 V =:= VHost, E =:= Name],
                            {reply, ok, St}
                    end
            end
    end;
handle_call({exchange_info, Name, VHost}, _From, St) ->
    Reply = case ets:lookup(?TAB, {exchange, VHost, Name}) of
                [{_, Info}] -> {ok, Info};
                [] -> {error, no_exchange}
            end,
    {reply, Reply, St};
handle_call({declare_queue, Name, Durable, Exclusive, AutoDelete, Tenant, Owner,
             VHost}, _From, St) ->
    {Reply, _Created, St1} = declare_queue_local(Name, Durable, Exclusive,
                                                 AutoDelete, Tenant, Owner,
                                                 VHost, St),
    {reply, Reply, St1};
handle_call({declare_queue_guarded, Name, Durable, Exclusive, AutoDelete, Tenant,
             Owner, Passive, Backend, VHost}, _From, St) ->
    {Declaration, Created, St1} = case Passive of
                                     true ->
                                         Access = queue_access_current(Name, Tenant,
                                                                       Owner, VHost),
                                         {case Access of
                                              ok -> {ok, Name};
                                              {error, _} = AccessError -> AccessError
                                          end, false, St};
                                     false ->
                                         declare_queue_local(Name, Durable, Exclusive,
                                                             AutoDelete, Tenant, Owner,
                                                             VHost, St)
                                 end,
    Result = case Declaration of
                 {ok, Queue} ->
                     case run_queue_operation(fun() -> Backend(Queue) end) of
                         {ok, Ready} when is_integer(Ready) ->
                             {ok, Queue, Ready, consumer_count_local(Queue, VHost)};
                         {error, _} = Error ->
                             rollback_queue_declare(Queue, Created, VHost),
                             Error;
                         Other ->
                             rollback_queue_declare(Queue, Created, VHost),
                             {error, {invalid_backend_result, Other}}
                     end;
                 {error, _} = Error ->
                     Error
             end,
    {reply, Result, St1};
handle_call({queue_info, Name, VHost}, _From, St) ->
    Reply = case ets:lookup(?TAB, {queue, VHost, Name}) of
                [{_, Info}] -> {ok, Info};
                [] -> {error, not_found}
            end,
    {reply, Reply, St};
handle_call({queue_operation, Name, Tenant, Owner, Generation, Operation, VHost},
            _From, St) ->
    Reply = case queue_access_expected(Name, Tenant, Owner, Generation, VHost) of
                ok -> run_queue_operation(Operation);
                {error, _} = Error -> Error
            end,
    {reply, Reply, St};
handle_call({delete_queue, Name, Tenant, IfUnused, VHost}, _From, St) ->
    case queue_tenant_matches(Name, Tenant, VHost) of
        true ->
            case IfUnused andalso consumer_count_local(Name, VHost) > 0 of
                true -> {reply, {error, in_use}, St};
                false -> {reply, remove_queue(Name, true, VHost), St}
            end;
        false ->
            {reply, {error, {tenant_conflict, existing_tenant(Name, VHost)}}, St}
    end;
handle_call({delete_queue_guarded, Name, Tenant, Owner, Generation, IfUnused,
             Delete, VHost}, _From, St) ->
    Reply = case queue_access_expected(Name, Tenant, Owner, Generation, VHost) of
                ok ->
                    case IfUnused andalso consumer_count_local(Name, VHost) > 0 of
                        true -> {error, in_use};
                        false ->
                            case run_queue_delete(Delete) of
                                ok -> remove_queue(Name, true, VHost);
                                {error, _} = Error -> Error
                            end
                    end;
                {error, _} = Error -> Error
            end,
    {reply, Reply, St};
handle_call({bind, Exchange, Queue, RK, Args, VHost}, _From, St) ->
    case {ets:member(?TAB, {queue, VHost, Queue}),
          ets:member(?TAB, {exchange, VHost, Exchange})} of
        {true, true} ->
            [{_, #{type := Type}}] = ets:lookup(?TAB, {exchange, VHost, Exchange}),
            case validate_binding_args(Type, Args) of
                ok ->
                    Key = {binding, VHost, Exchange, Queue, RK},
                    Bindings = case ets:lookup(?TAB, Key) of
                                   [{_, Existing}] -> Existing;
                                   [] -> []
                               end,
                    true = ets:insert(?TAB, {Key, [Args | lists:delete(Args, Bindings)]}),
                    {reply, ok, St};
                {error, _} = Error ->
                    {reply, Error, St}
            end;
        {false, _} ->
            {reply, {error, no_queue}, St};
        _ ->
            {reply, {error, no_exchange}, St}
    end;
handle_call({unbind, Exchange, Queue, RK, Args, VHost}, _From, St) ->
    Key = {binding, VHost, Exchange, Queue, RK},
    case ets:lookup(?TAB, Key) of
        [{_, Bindings}] ->
            Remaining = lists:delete(Args, Bindings),
            case Remaining of
                [] ->
                    ets:delete(?TAB, Key),
                    case Remaining =/= Bindings of
                        true -> maybe_auto_delete_exchanges([{VHost, Exchange}]);
                        false -> ok
                    end;
                _ -> true = ets:insert(?TAB, {Key, Remaining})
            end;
        [] -> ok
    end,
    {reply, ok, St};
handle_call({queues_for, <<>>, RK, _Headers, VHost}, _From, St) ->
    {reply, case ets:member(?TAB, {queue, VHost, RK}) of
                true -> [RK];
                false -> []
            end, St};
handle_call({queues_for, Exchange, RoutingKey, Headers, VHost}, _From, St) ->
    case ets:lookup(?TAB, {exchange, VHost, Exchange}) of
        [] ->
            {reply, [], St};
        [{_, #{type := Type}}] ->
            Queues = [Q || {{binding, V, E, Q, Key}, Bindings} <- ets:tab2list(?TAB),
                           V =:= VHost, E =:= Exchange,
                           binding_matches(Type, Bindings, Key, RoutingKey, Headers)],
            {reply, lists:usort(Queues), St}
    end;
handle_call({register_consumer, Queue, Owner, Channel, Tag, Exclusive, Tenant,
             Registration, VHost}, _From, St) ->
    Key = {Owner, Channel, Tag},
    case queue_tenant_matches(Queue, Tenant, VHost) of
        false ->
            {reply, {error, {tenant_conflict, existing_tenant(Queue, VHost)}}, St};
        true ->
            case ets:lookup(?TAB, {queue, VHost, Queue}) of
                [{_, Info}] ->
                    case queue_owner_allowed(Info, Owner) of
                        false ->
                            {reply, {error, exclusive_queue}, St};
                        true ->
                            Count = consumer_count_local(Queue, VHost),
                            case (Exclusive andalso Count > 0) orelse
                                 lists:any(fun(#{exclusive := E}) -> E end,
                                           queue_consumers_local(Queue, VHost)) of
                                true ->
                                    {reply, {error, in_use}, St};
                                false ->
                                    case ets:member(?CONSUMERS, Key) of
                                        true -> {reply, {error, consumer_exists}, St};
                                        false ->
                                            true = ets:insert(?CONSUMERS,
                                                              {Key, #{queue => Queue,
                                                                     vhost => VHost,
                                                                     owner => Owner,
                                                                     channel => Channel,
                                                                     tag => Tag,
                                                                     exclusive => Exclusive,
                                                                     registration => Registration}}),
                                            true = ets:insert(?TAB, {{queue, VHost, Queue},
                                                                     Info#{auto_delete_used => true}}),
                                            {reply, ok, monitor_owner(Owner, St)}
                                    end
                            end
                    end;
                [] ->
                    {reply, {error, no_queue}, St}
            end
    end;
handle_call({unregister_consumer, Owner, Channel, Tag}, _From, St) ->
    Key = {Owner, Channel, Tag},
    case ets:take(?CONSUMERS, Key) of
        [{_, #{queue := Queue, vhost := VHost}}] ->
            maybe_auto_delete(Queue, VHost),
            {reply, ok, St};
        [] ->
            {reply, ok, St}
    end;
handle_call({unregister_connection, Owner}, _From, St) ->
    {reply, ok, release_connection(Owner, St)};
handle_call({consumer_info, Owner, Channel, Tag}, _From, St) ->
    Reply = case ets:lookup(?CONSUMERS, {Owner, Channel, Tag}) of
                [{_, Info}] -> {ok, Info};
                [] -> {error, not_found}
            end,
    {reply, Reply, St};
handle_call({consumer_count, Queue, VHost}, _From, St) ->
    {reply, consumer_count_local(Queue, VHost), St};
handle_call({exchange_type, Name, VHost}, _From, St) ->
    Reply = case ets:lookup(?TAB, {exchange, VHost, Name}) of
                [{_, #{type := T}}] -> {ok, T};
                [] -> {error, no_exchange}
            end,
    {reply, Reply, St};
handle_call({queue_exists, Name, VHost}, _From, St) ->
    {reply, ets:member(?TAB, {queue, VHost, Name}), St};
handle_call({queue_tenant, Name, VHost}, _From, St) ->
    Reply = case ets:lookup(?TAB, {queue, VHost, Name}) of
                [{_, #{tenant_id := Tenant}}] -> {ok, Tenant};
                [] -> {error, not_found}
            end,
    {reply, Reply, St};
handle_call({queue_names, VHost}, _From, St) ->
    {reply, [N || {{queue, V, N}, _} <- ets:tab2list(?TAB), V =:= VHost], St};
handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) -> {noreply, St}.
handle_info({'DOWN', _Ref, process, Owner, _Reason}, St) ->
    {noreply, release_connection(Owner, St)};
handle_info(_Msg, St) -> {noreply, St}.
terminate(_Reason, _St) -> ok.
code_change(_OldVsn, St, _Extra) -> {ok, St}.

%%%_* Helpers --------------------------------------------------------------

declare_queue_local(Name0, Durable, Exclusive, AutoDelete, Tenant, Owner, VHost, St) ->
    Name = case Name0 of
               <<>> -> generated_name();
               _ -> Name0
           end,
    case ets:lookup(?TAB, {queue, VHost, Name}) of
        [{_, Info}] ->
            Info0 = ensure_queue_generation(Info),
            case queue_tenant_matches(Name, Tenant, VHost) of
                false ->
                    {{error, {tenant_conflict, maps:get(tenant_id, Info0)}},
                     false, St};
                true ->
                    case queue_equivalent(Info0, Durable, Exclusive, AutoDelete) of
                        ok ->
                            case queue_owner_allowed(Info0, Owner) of
                                true ->
                                    Info1 = case maps:get(tenant_id, Info0, undefined) of
                                                undefined when Tenant =/= undefined ->
                                                    Info0#{tenant_id => Tenant};
                                                _ -> Info0
                                            end,
                                    true = ets:insert(?TAB, {{queue, VHost, Name}, Info1}),
                                    {{ok, Name}, false,
                                     monitor_queue_owner(Info1, Owner, St)};
                                false ->
                                    {{error, exclusive_queue}, false, St}
                            end;
                        {error, _} = Error ->
                            {Error, false, St}
                    end
            end;
        [] ->
            Info = #{durable => Durable, exclusive => Exclusive,
                     auto_delete => AutoDelete, auto_delete_used => false,
                     tenant_id => Tenant, owner => Owner,
                     generation => erlang:unique_integer([positive])},
            true = ets:insert(?TAB, {{queue, VHost, Name}, Info}),
            {{ok, Name}, true, monitor_queue_owner(Info, Owner, St)}
    end.

ensure_queue_generation(Info) ->
    case maps:is_key(generation, Info) of
        true -> Info;
        false -> Info#{generation => erlang:unique_integer([positive])}
    end.

rollback_queue_declare(_Queue, false, _VHost) ->
    ok;
rollback_queue_declare(Queue, true, VHost) ->
    remove_queue(Queue, false, VHost).

queue_access_current(Name, Tenant, Owner, VHost) ->
    case ets:lookup(?TAB, {queue, VHost, Name}) of
        [{_, Info}] -> queue_access_info(Info, Tenant, Owner);
        [] -> {error, no_queue}
    end.

queue_access_expected(Name, Tenant, Owner, Generation, VHost) ->
    case ets:lookup(?TAB, {queue, VHost, Name}) of
        [{_, Info}] ->
            case maps:get(generation, Info, undefined) =:= Generation of
                true -> queue_access_info(Info, Tenant, Owner);
                false -> {error, stale_queue}
            end;
        [] -> {error, no_queue}
    end.

queue_access_info(#{tenant_id := Existing} = Info, Tenant, Owner) ->
    case Existing =:= undefined orelse Existing =:= Tenant of
        false -> {error, {tenant_conflict, Existing}};
        true ->
            case queue_owner_allowed(Info, Owner) of
                true -> ok;
                false -> {error, exclusive_queue}
            end
    end;
queue_access_info(_Info, _Tenant, _Owner) ->
    {error, no_queue}.

run_queue_operation(Operation) ->
    try Operation() of
        Result -> Result
    catch
        Class:Reason -> {error, {operation_crashed, Class, Reason}}
    end.

exchange_equivalent(VHost, Name, Declared) ->
    [{_, Existing}] = ets:lookup(?TAB, {exchange, VHost, Name}),
    Checks = [{durable, durable_mismatch},
              {auto_delete, auto_delete_mismatch},
              {internal, internal_mismatch}],
    case [Error || {Key, Error} <- Checks,
                   maps:get(Key, Existing, false) =/= maps:get(Key, Declared)] of
        [] -> ok;
        [Error | _] -> {error, {precondition_failed, Error}}
    end.

queue_equivalent(Info, Durable, Exclusive, AutoDelete) ->
    Checks = [{durable, Durable, durable_mismatch},
              {exclusive, Exclusive, exclusive_mismatch},
              {auto_delete, AutoDelete, auto_delete_mismatch}],
    case [Error || {Key, Expected, Error} <- Checks,
                   maps:get(Key, Info, false) =/= Expected] of
        [] -> ok;
        [Error | _] -> {error, {precondition_failed, Error}}
    end.

queue_owner_allowed(#{exclusive := true, owner := Owner}, Owner) ->
    Owner =:= undefined orelse is_process_alive(Owner);
queue_owner_allowed(#{exclusive := true}, _Owner) ->
    false;
queue_owner_allowed(_Info, _Owner) ->
    true.

queue_tenant_matches(Name, Tenant, VHost) ->
    case ets:lookup(?TAB, {queue, VHost, Name}) of
        [] -> true;
        [{_, #{tenant_id := Existing}}] ->
            Existing =:= undefined orelse Existing =:= Tenant
    end.

existing_tenant(Name, VHost) ->
    case ets:lookup(?TAB, {queue, VHost, Name}) of
        [{_, #{tenant_id := Tenant}}] -> Tenant;
        [] -> undefined
    end.

exchange_in_use(VHost, Name) ->
    [] =/= [K || {{binding, V, E, _, _}, _} = K <- ets:tab2list(?TAB),
                  V =:= VHost, E =:= Name].

maybe_auto_delete_exchanges(Scopes) ->
    lists:foreach(
      fun({VHost, Name}) ->
              case ets:lookup(?TAB, {exchange, VHost, Name}) of
                  [{_, #{auto_delete := true}}] ->
                      case exchange_in_use(VHost, Name) of
                          false -> ets:delete(?TAB, {exchange, VHost, Name});
                          true -> ok
                      end;
                  _ -> ok
              end
      end, lists:usort(Scopes)).

remove_queue(Name, Notify, VHost) ->
    Consumers = queue_consumers_local(Name, VHost),
    Exchanges = [{VHost, E} || {{binding, V, E, Q, _}, _} <- ets:tab2list(?TAB),
                              V =:= VHost, Q =:= Name],
    _ = ets:delete(?TAB, {queue, VHost, Name}),
    _ = [ets:delete(?TAB, Key) || {{binding, V, _, Q, _} = Key, _}
                                     <- ets:tab2list(?TAB),
                                 V =:= VHost, Q =:= Name],
    maybe_auto_delete_exchanges(Exchanges),
    lists:foreach(
      fun(#{owner := Owner, channel := Channel, tag := Tag,
            registration := Registration}) ->
              _ = ets:delete(?CONSUMERS, {Owner, Channel, Tag}),
              case Notify of
                  true -> Owner ! {amqp_queue_deleted, Channel, Tag, Registration};
                  false -> ok
              end
      end, Consumers),
    ok.

consumer_count_local(Queue, VHost) ->
    length(queue_consumers_local(Queue, VHost)).

queue_consumers_local(Queue, VHost) ->
    [Consumer || {_, Consumer = #{queue := Q, vhost := V}} <- ets:tab2list(?CONSUMERS),
                Q =:= Queue, V =:= VHost].

monitor_queue_owner(#{exclusive := true, owner := Owner}, Owner, St)
  when is_pid(Owner) ->
    monitor_owner(Owner, St);
monitor_queue_owner(_Info, _Owner, St) ->
    St.

monitor_owner(Owner, #{monitors := Monitors} = St) ->
    case maps:is_key(Owner, Monitors) of
        true -> St;
        false ->
            Ref = erlang:monitor(process, Owner),
            St#{monitors => Monitors#{Owner => Ref}}
    end.

demonitor_owner(Owner, #{monitors := Monitors} = St) ->
    case maps:take(Owner, Monitors) of
        {Ref, Rest} ->
            _ = erlang:demonitor(Ref, [flush]),
            St#{monitors => Rest};
        error -> St
    end.

release_connection(Owner, St) ->
    Keys = [K || {K, #{owner := O}} <- ets:tab2list(?CONSUMERS), O =:= Owner],
    ConsumerQueues = lists:usort([{V, Q} || {_, #{queue := Q, vhost := V, owner := O}}
                                      <- ets:tab2list(?CONSUMERS), O =:= Owner]),
    ExclusiveQueues = [{V, Q} || {{queue, V, Q}, #{exclusive := true, owner := O}}
                           <- ets:tab2list(?TAB), O =:= Owner],
    Queues = lists:usort(ConsumerQueues ++ ExclusiveQueues),
    lists:foreach(fun(K) -> ets:delete(?CONSUMERS, K) end, Keys),
    lists:foreach(fun({V, Q}) -> maybe_auto_delete(Q, V) end, Queues),
    Exclusive = [{V, Q, Info} || {V, Q} <- Queues,
                     {ok, Info = #{exclusive := true, owner := O}}
                         <- [queue_info_local(Q, V)], O =:= Owner],
    lists:foreach(
      fun({V, Name, Info}) ->
              remove_queue(Name, false, V),
              delete_persistent_queue(Name, V, Info)
      end, Exclusive),
    demonitor_owner(Owner, St).

maybe_auto_delete(Queue, VHost) ->
    case queue_info_local(Queue, VHost) of
        {ok, #{auto_delete := true, auto_delete_used := true} = Info} ->
            case consumer_count_local(Queue, VHost) of
                0 ->
                    remove_queue(Queue, false, VHost),
                    delete_persistent_queue(Queue, VHost, Info);
                _ -> ok
            end;
        _ -> ok
    end.

run_queue_delete(Delete) ->
    try Delete() of
        ok -> ok;
        {error, _} = Error -> Error;
        Other -> {error, {invalid_delete_result, Other}}
    catch
        Class:Reason -> {error, {delete_crashed, Class, Reason}}
    end.

delete_persistent_queue(Queue, VHost, #{tenant_id := Tenant}) when is_binary(Tenant) ->
    StorageQueue = storage_queue(Queue, VHost),
    case whereis(broker_subscription_worker) of
        undefined -> ok;
        _ ->
            try broker_subscription:delete_queue(StorageQueue, Tenant) of
                _ -> ok
            catch
                _:_ -> ok
            end
    end;
delete_persistent_queue(_Queue, _VHost, _Info) ->
    ok.

queue_info_local(Queue, VHost) ->
    case ets:lookup(?TAB, {queue, VHost, Queue}) of
        [{_, Info}] -> {ok, Info};
        [] -> {error, not_found}
    end.

normalize_type(<<>>) -> direct;
normalize_type(<<"direct">>) -> direct;
normalize_type(<<"fanout">>) -> fanout;
normalize_type(<<"topic">>) -> topic;
normalize_type(<<"headers">>) -> headers;
normalize_type(_) -> direct.

generated_name() ->
    %% RabbitMQ clients (including the official Java client) ask the broker to
    %% pick a name by sending an empty `queue.declare'. The router stores the
    %% queue under the subject `amqp/<name>' and its filter grammar rejects
    %% `+' or `#' inside a level, so plain `base64:encode/1' is unusable here:
    %% it can emit `+' or `/', which made the broker reject its own generated
    %% name with `{invalid_filter, ...}' and close the channel with 406. Use
    %% the shared URL-safe alphabet (also what the vhost storage namespace
    %% uses) so every generated name is registrable.
    <<"amq.gen-", (broker_core_encoding:base64url(crypto:strong_rand_bytes(9)))/binary>>.

validate_binding_args(headers, Args) when is_map(Args) ->
    case maps:get(<<"x-match">>, Args, <<"all">>) of
        <<"all">> -> ok;
        <<"any">> -> ok;
        Other -> {error, {invalid_x_match, Other}}
    end;
validate_binding_args(_Type, _Args) ->
    ok.

binding_matches(headers, [Binding | Rest], _Key, _RoutingKey, Headers) ->
    headers_match(Binding, Headers) orelse binding_matches(headers, Rest, _Key, _RoutingKey, Headers);
binding_matches(headers, [], _Key, _RoutingKey, _Headers) ->
    false;
binding_matches(Type, _Bindings, Key, RoutingKey, _Headers) ->
    key_matches(Type, Key, RoutingKey).

headers_match(Binding, Headers) ->
    Match = maps:get(<<"x-match">>, Binding, <<"all">>),
    Predicate = case Match of
                    <<"all">> -> fun matches_all/2;
                    <<"any">> -> fun matches_any/2
                end,
    Predicate(maps:remove(<<"x-match">>, Binding), Headers).

matches_all(Binding, Headers) ->
    lists:all(fun({Key, Value}) -> header_matches(Key, Value, Headers) end,
              maps:to_list(Binding)).

matches_any(Binding, Headers) ->
    lists:any(fun({Key, Value}) -> header_matches(Key, Value, Headers) end,
              maps:to_list(Binding)).

header_matches(Key, Value, Headers) ->
    case maps:find(Key, Headers) of
        {ok, Value} -> true;
        _ -> false
    end.

key_matches(direct, Binding, Routing) ->
    Binding =:= Routing;
key_matches(fanout, _Binding, _Routing) ->
    true;
%% AMQP topic matching: `*' is exactly one word, `#' is zero or more words.
key_matches(topic, Binding, Routing) ->
    topic_match(words(Binding), words(Routing)).

words(Bin) -> binary:split(Bin, <<".">>, [global]).

topic_match([], []) -> true;
topic_match([<<"#">>], _Rest) -> true;
topic_match([<<"#">> | B], R) -> topic_match(B, R) orelse (R =/= [] andalso topic_match([<<"#">> | B], tl(R)));
topic_match([<<"*">> | B], [_ | R]) -> topic_match(B, R);
topic_match([W | B], [W | R]) -> topic_match(B, R);
topic_match(_, _) -> false.
