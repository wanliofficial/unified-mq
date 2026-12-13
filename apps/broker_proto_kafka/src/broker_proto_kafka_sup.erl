-module(broker_proto_kafka_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

%% The group coordinator starts before the listeners: a connection that joins
%% a group must never find the coordinator missing.
init([]) ->
    Group = #{id => kafka_group,
              start => {kafka_group, start_link, []},
              restart => permanent,
              shutdown => 5000,
              type => worker,
              modules => [kafka_group]},
    %% K-08: the logical-offset index drains each partition once and serves
    %% Fetch/Produce/latest-offset from a counter plus sparse anchors. It starts
    %% before the listeners so the first Fetch finds it; if it is ever down,
    %% `kafka_conn' catches the exit and falls back to the old full scan.
    Index = #{id => kafka_topic_index,
              start => {kafka_topic_index, start_link, []},
              restart => permanent,
              shutdown => 5000,
              type => worker,
              modules => [kafka_topic_index]},
    %% K-10: log retention. It runs after the index so the pre-delete hook it
    %% installs always has an index to move, and before the listeners so the
    %% first Fetch already sees a bounded log.
    Retention = #{id => kafka_retention,
                  start => {kafka_retention, start_link, []},
                  restart => permanent,
                  shutdown => 5000,
                  type => worker,
                  modules => [kafka_retention]},
    %% K-11: topic registry. CreateTopics registers a name here, DeleteTopics
    %% unregisters it and AlterConfigs stores the per-topic retention override
    %% that `kafka_retention' reads. It starts after the retention worker so the
    %% override is visible on the first sweep.
    Topics = #{id => kafka_topics,
               start => {kafka_topics, start_link, [#{}]},
               restart => permanent,
               shutdown => 5000,
               type => worker,
               modules => [kafka_topics]},
    %% K-14: consumer-lag reporter. It reads committed offsets from
    %% `kafka_group' and high watermarks from `kafka_topic_index' (both started
    %% above), then refreshes the scalar `kafka_consumer_lag_max' gauge. It only
    %% observes: it never changes offsets, retention or delivery.
    Lag = #{id => kafka_lag,
            start => {kafka_lag, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [kafka_lag]},
    Children = [Group, Index, Retention, Topics, Lag |
                [listener_spec(S) || S <- listeners()]],
    {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, Children}}.

listeners() ->
    application:get_env(broker_proto_kafka, listeners, []).

listener_spec(Spec) when is_map(Spec) ->
    Port = maps:get(port, Spec),
    Ref = maps:get(ref, Spec, {kafka, Port}),
    %% S6: TLS is a listener-wide decision; `transport/0' reads the
    %% configured PEM paths and returns ranch_tcp when disabled.
    {Transport, TlsOpts} = broker_security_tls:transport(),
    TransOpts = #{socket_opts => [{port, Port} | TlsOpts],
                  num_acceptors => maps:get(num_acceptors, Spec, 10),
                  max_connections => maps:get(max_connections, Spec, 1024)},
    (ranch:child_spec(Ref, Transport, TransOpts, kafka_listener, #{}))#{
        restart => transient
    }.
