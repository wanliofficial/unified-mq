%% @doc Supervisor for the JT/T 1078 stream front-end.
%%
%% One ranch listener child per configured spec, nothing else. `one_for_all' at
%% 1/5 s: a listener that cannot bind is a boot failure, and a listener that
%% dies later takes the rest down with it rather than leaving a port nobody
%% reads.
-module(broker_proto_jt1078_sup).
-behaviour(supervisor).
-export([start_link/0, init/1]).

start_link() -> supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Children = case enabled() of
                   false -> [];
                   true -> [listener_spec(S) || S <- listeners()]
               end,
    {ok, {#{strategy => one_for_all, intensity => 1, period => 5}, Children}}.

enabled() -> application:get_env(broker_proto_jt1078, enabled, false) =:= true.
listeners() -> application:get_env(broker_proto_jt1078, listeners, []).

listener_spec(Spec) when is_map(Spec) ->
    Port = maps:get(port, Spec),
    Ref = maps:get(ref, Spec, {jt1078, Port}),
    {Transport, TlsOpts} = broker_security_tls:transport(),
    Ip = maps:get(ip, Spec, {0, 0, 0, 0}),
    TransOpts = #{socket_opts => [{port, Port}, {ip, Ip} | TlsOpts],
                  num_acceptors => maps:get(num_acceptors, Spec, 10),
                  max_connections => maps:get(max_connections, Spec,
                                              max_connections())},
    (ranch:child_spec(Ref, Transport, TransOpts, jt1078_listener, #{}))#{
        restart => transient}.

max_connections() ->
    application:get_env(broker_proto_jt1078, max_connections, 1024).