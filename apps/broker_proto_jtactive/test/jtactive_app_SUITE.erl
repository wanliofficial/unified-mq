%% @doc broker_proto_jtactive boot postures: ship default zero children,
%% enabled starts one child per listener, and the credential guard is
%% surgical.
-module(jtactive_app_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [disabled_starts_with_no_children,
          enabled_starts_one_listener,
          require_auth_naming_jtactive_is_refused,
          unrelated_require_auth_still_starts].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_retain),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_jtactive),
    Config.

end_per_suite(_Config) -> ok.

init_per_testcase(Case, Config0) ->
    stop_all(),
    DataDir = filename:join([?config(priv_dir, Config0), atom_to_list(Case), "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 1),
    ok = application:set_env(broker_router, partitions, 1),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_security, users, []),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_jtactive, enabled, false),
    ok = application:set_env(broker_proto_jtactive, listeners, []),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    Config0.

end_per_testcase(_Case, _Config) -> stop_all(), ok.

stop_all() ->
    _ = application:stop(broker_proto_jtactive),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_security),
    _ = application:stop(broker_event),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    ok.

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok;
                  {error, Other} -> exit({create_partition, P, Other})
              end
      end, broker_queue:partition_ids()).

disabled_starts_with_no_children(_Config) ->
    {ok, _} = application:ensure_all_started(broker_proto_jtactive, temporary),
    Pid = whereis(broker_proto_jtactive_sup),
    ?assert(is_pid(Pid)),
    ?assertEqual([], supervisor:which_children(Pid)).

enabled_starts_one_listener(_Config) ->
    ok = application:set_env(broker_proto_jtactive, enabled, true),
    ok = application:set_env(broker_proto_jtactive, listeners, [#{port => 0}]),
    {ok, _} = application:ensure_all_started(broker_proto_jtactive, temporary),
    Pid = whereis(broker_proto_jtactive_sup),
    ?assertMatch([_], supervisor:which_children(Pid)).

require_auth_naming_jtactive_is_refused(_Config) ->
    ok = application:set_env(broker_security, require_auth, [<<"jtactive">>]),
    ok = application:set_env(broker_proto_jtactive, enabled, true),
    ok = application:set_env(broker_proto_jtactive, listeners, [#{port => 0}]),
    ?assertMatch({error, {broker_proto_jtactive,
                          {{require_auth_unsupported, jtactive}, _}}},
                 application:ensure_all_started(broker_proto_jtactive, temporary)).

unrelated_require_auth_still_starts(_Config) ->
    ok = application:set_env(broker_security, require_auth, [<<"mqtt">>]),
    ok = application:set_env(broker_proto_jtactive, enabled, true),
    ok = application:set_env(broker_proto_jtactive, listeners, [#{port => 0}]),
    ?assertMatch({ok, _}, application:ensure_all_started(broker_proto_jtactive, temporary)).