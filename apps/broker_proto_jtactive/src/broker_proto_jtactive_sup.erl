%% @doc Supervisor for the JT/T active-safety attachment front-end. One ranch listener per
%% configured spec; `one_for_all' at 1/5 s.
-module(broker_proto_jtactive_sup).
-behaviour(supervisor).
-export([start_link/0, init/1]).

start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Children = case enabled() of
                   false -> [];
                   true -> [listener_spec(S) || S <- listeners()]
               end,
    {ok, {#{strategy => one_for_all, intensity => 1, period => 5}, Children}}.

enabled() -> application:get_env(broker_proto_jtactive, enabled, false) =:= true.
listeners() -> application:get_env(broker_proto_jtactive, listeners, []).

listener_spec(Spec) when is_map(Spec) ->
    Port = maps:get(port, Spec),
    Ref = maps:get(ref, Spec, {jtactive, Port}),
    {Transport, TlsOpts} = broker_security_tls:transport(),
    Ip = maps:get(ip, Spec, {0, 0, 0, 0}),
    TransOpts = #{socket_opts => [{port, Port}, {ip, Ip} | TlsOpts],
                  num_acceptors => maps:get(num_acceptors, Spec, 10),
                  max_connections => maps:get(max_connections, Spec,
                                              max_connections())},
    (ranch:child_spec(Ref, Transport, TransOpts, jtactive_listener, #{}))#{
        restart => transient}.

max_connections() ->
    application:get_env(broker_proto_jtactive, max_connections, 1024).
