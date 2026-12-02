%% @doc Supervisor for the CoAP front-end.
%%
%% One listener child per configured spec, and nothing else: unlike MQTT-SN
%% there is no per-session process to supervise. CoAP has no session -- a
%% datagram carries its own Message ID, token and options, and the adapter's
%% per-endpoint state (dedup window, Block1 reassembly) is bounded bookkeeping
%% inside the listener, which is also the only UDP socket owner
%% (ADR-022's shape, applied to a request/response protocol).
%%
%% `one_for_all' at 1/5 s like every other protocol app: a listener that cannot
%% bind is a boot failure, and a listener that dies later takes the rest down
%% with it rather than leaving a port nobody reads.
-module(broker_proto_coap_sup).

-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Children = case enabled() of
                   false -> [];
                   true -> oscore_children() ++ [listener_spec(S) || S <- listeners()]
               end,
    {ok, {#{strategy => one_for_all, intensity => 1, period => 5}, Children}}.

%% The store starts only when at least one listener declares an OSCORE posture.
%% A deployment that never enables OSCORE keeps today's child list byte for byte
%% (ADR-037 D4/D5: default zero change).
oscore_children() ->
    case lists:any(fun(S) -> listener_posture(S) =/= disabled end, listeners()) of
        false ->
            [];
        true ->
            [store_spec()]
    end.

listener_posture(Spec) when is_map(Spec) ->
    maps:get(oscore, Spec, disabled).

%% One store for the whole front-end, before any listener: a listener may not
%% accept a single protected datagram before its replay windows are loaded.
store_spec() ->
    DataDir = application:get_env(broker_proto_coap, data_dir, "data"),
    Opts = #{mode => application:get_env(broker_proto_coap, oscore_replay_mode,
                                         durable),
             dir => filename:join([DataDir, "oscore"]),
             flush_ms => application:get_env(broker_proto_coap, oscore_flush_ms,
                                             1000),
             flush_advances => application:get_env(broker_proto_coap,
                                                  oscore_flush_advances, 64),
             users => broker_security:users()},
    #{id => coap_oscore_store,
      start => {coap_oscore_store, start_link, [Opts]},
      restart => permanent,
      shutdown => 5000,
      type => worker,
      modules => [coap_oscore_store]}.

enabled() ->
    application:get_env(broker_proto_coap, enabled, false) =:= true.

listeners() ->
    application:get_env(broker_proto_coap, listeners, []).

%% The UDP socket is opened by the listener itself rather than by a ranch
%% transport: CoAP has one socket for the whole front-end, and a bad bind must
%% fail `init/1' so the app never starts half-listening.
listener_spec(Spec) when is_map(Spec) ->
    Port = maps:get(port, Spec),
    #{id => {coap_listener, Port},
      start => {coap_listener, start_link, [Spec]},
      restart => transient,
      shutdown => 5000,
      type => worker,
      modules => [coap_listener]}.
