%% @doc Unit tests for `kafka_topics', the K-11 topic registry.
%%
%% The registry is a small ETS map plus one atomically-rewritten term file. It is
%% tested against a real `<data_dir>/kafka_topics/state' so the durability path
%% (write-before-ETS, reload-on-boot) is exercised, not a fake.
-module(kafka_topics_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-export([all/0, init_per_suite/1, end_per_suite/1,
         init_per_testcase/2, end_per_testcase/2]).
-export([register_then_lookup_and_list/1,
         register_rejects_a_duplicate/1,
         register_rejects_an_invalid_name/1,
         delete_is_idempotent/1,
         set_retention_roundtrips_and_clears/1,
         set_retention_on_unknown_topic_is_not_found/1,
         register_survives_a_restart/1,
         delete_survives_a_restart/1]).

all() ->
    [register_then_lookup_and_list,
     register_rejects_a_duplicate,
     register_rejects_an_invalid_name,
     delete_is_idempotent,
     set_retention_roundtrips_and_clears,
     set_retention_on_unknown_topic_is_not_found,
     register_survives_a_restart,
     delete_survives_a_restart].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(Case, Config) ->
    stop(),
    DataDir = filename:join([?config(priv_dir, Config), atom_to_list(Case)]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    StatePath = filename:join([DataDir, "state"]),
    {ok, Pid} = kafka_topics:start_link(#{state_path => StatePath}),
    unlink(Pid),
    [{state_path, StatePath} | Config].

end_per_testcase(_Case, _Config) ->
    stop(),
    ok.

stop() ->
    case whereis(kafka_topics) of
        undefined -> ok;
        Pid -> gen_server:stop(Pid)
    end.

%%%_* Cases --------------------------------------------------------------

%% A register returns a 16-byte topic id that lookup and list both report.
register_then_lookup_and_list(_Config) ->
    ?assertEqual([], kafka_topics:list()),
    {ok, Id} = kafka_topics:register(<<"t">>, #{}),
    ?assertEqual(16, byte_size(Id)),
    {ok, Entry} = kafka_topics:lookup(<<"t">>),
    ?assertMatch(#{name := <<"t">>, topic_id := Id, retention_ms := undefined},
                 Entry),
    [Same] = kafka_topics:list(),
    ?assertEqual(Entry, Same),
    ?assertEqual(error, kafka_topics:lookup(<<"missing">>)).

%% A second register of the same name is `{error, exists}'.
register_rejects_a_duplicate(_Config) ->
    {ok, _} = kafka_topics:register(<<"dup">>, #{}),
    ?assertEqual({error, exists}, kafka_topics:register(<<"dup">>, #{})).

%% Empty names, whitespace and control characters are rejected; a 249-byte name
%% is accepted and a 250-byte one is not.
register_rejects_an_invalid_name(_Config) ->
    ?assertEqual({error, invalid_name}, kafka_topics:register(<<>>, #{})),
    ?assertEqual({error, invalid_name}, kafka_topics:register(<<"a b">>, #{})),
    ?assertEqual({error, invalid_name}, kafka_topics:register(<<"a\nb">>, #{})),
    Max = binary:copy(<<"a">>, 249),
    {ok, _} = kafka_topics:register(Max, #{}),
    TooLong = binary:copy(<<"b">>, 250),
    ?assertEqual({error, invalid_name}, kafka_topics:register(TooLong, #{})).

%% delete is idempotent: a known name is removed, an unknown one is still ok.
delete_is_idempotent(_Config) ->
    {ok, _} = kafka_topics:register(<<"gone">>, #{}),
    ?assertEqual(ok, kafka_topics:delete(<<"gone">>)),
    ?assertEqual(error, kafka_topics:lookup(<<"gone">>)),
    ?assertEqual(ok, kafka_topics:delete(<<"gone">>)),
    ?assertEqual(ok, kafka_topics:delete(<<"never">>)).

%% set_retention stores a positive value, retention_ms reports it, and undefined
%% clears it. A non-positive value is invalid.
set_retention_roundtrips_and_clears(_Config) ->
    {ok, _} = kafka_topics:register(<<"r">>, #{}),
    ?assertEqual(undefined, kafka_topics:retention_ms(<<"r">>)),
    ?assertEqual(ok, kafka_topics:set_retention(<<"r">>, 60000)),
    ?assertEqual(60000, kafka_topics:retention_ms(<<"r">>)),
    ?assertEqual(ok, kafka_topics:set_retention(<<"r">>, undefined)),
    ?assertEqual(undefined, kafka_topics:retention_ms(<<"r">>)),
    ?assertEqual({error, invalid_value}, kafka_topics:set_retention(<<"r">>, 0)),
    ?assertEqual({error, invalid_value}, kafka_topics:set_retention(<<"r">>, -1)).

%% Configuring a topic that was never registered has no honest reading: NOT_FOUND.
set_retention_on_unknown_topic_is_not_found(_Config) ->
    ?assertEqual({error, not_found}, kafka_topics:set_retention(<<"nope">>, 1000)).

%% A registration (and its retention override) is on disk and comes back after a
%% restart: the file is written before the ETS change.
register_survives_a_restart(Config) ->
    {ok, Id} = kafka_topics:register(<<"keep">>, #{retention_ms => 1234}),
    stop(),
    {ok, Pid} = kafka_topics:start_link(#{state_path => ?config(state_path, Config)}),
    unlink(Pid),
    {ok, Entry} = kafka_topics:lookup(<<"keep">>),
    ?assertMatch(#{name := <<"keep">>, topic_id := Id, retention_ms := 1234},
                 Entry).

%% A deletion is durable too: the name must not come back after a restart.
delete_survives_a_restart(Config) ->
    {ok, _} = kafka_topics:register(<<"drop">>, #{}),
    ?assertEqual(ok, kafka_topics:delete(<<"drop">>)),
    stop(),
    {ok, Pid} = kafka_topics:start_link(#{state_path => ?config(state_path, Config)}),
    unlink(Pid),
    ?assertEqual(error, kafka_topics:lookup(<<"drop">>)),
    ?assertEqual([], kafka_topics:list()).
