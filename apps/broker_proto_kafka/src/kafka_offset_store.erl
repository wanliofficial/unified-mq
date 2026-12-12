%% @doc Durable store for committed consumer-group offsets (K-06).
%%
%% Kafka keeps committed offsets in the `__consumer_offsets' topic; this module
%% follows the same shape on top of `broker_storage': every OffsetCommit becomes
%% one record appended to a private partition, and the coordinator replays that
%% partition at boot to rebuild its in-memory `offsets' map. The alternative --
%% a bespoke file format -- was rejected in §6 because it would duplicate the
%% WAL's crash/CRC/group-commit handling for no gain.
%%
%% Why a separate `data_dir':
%%   * `wal_gc' scans `{broker_storage data_dir}/wal/*' and deletes whole
%%     segments under the retention policy. Offset commits are a compaction
%%     concern (K-10), not a retention one, so they live under
%%     `{data_dir}/kafka_offsets/wal/*', where that collector never looks;
%%   * the partition id is a reserved negative sentinel, because
%%     `broker_storage_wal_sup' keys its children by `{wal_writer, Id}' globally
%%     and must not collide with `broker_queue''s 0..N-1 partitions.
%%
%% The log is append-only and replayed last-write-wins. It is *not* compacted:
%% a long-lived group that commits on every poll grows the log without bound.
%% Bounded/compacted storage is K-10's job; until then this is the documented
%% cost of restart durability.
%%
%% Enabled by default (`offset_persistence' is `true' unless configured off).
%% The standalone `kafka_group_SUITE' exercises the coordinator without starting
%% `broker_storage', so it opts out.
-module(kafka_offset_store).

-include_lib("broker_core/include/broker_message.hrl").

-export([open/0, close/1, append/2, delete_group/2, replay/1]).

-export_type([store/0]).

%% Reserved storage partition. Negative so it can never collide with a
%% `broker_queue' partition (`partition_ids/0' is `0..N-1').
-define(OFFSET_PARTITION, -1).
%% Replay page size. The whole log ends up in memory anyway; a page just keeps
%% the read path from materializing the segment file in one list.
-define(REPLAY_LIMIT, 500).
-define(DESTINATION, <<"kafka/__consumer_offsets">>).

%% `disabled' is the no-store case (env off). Otherwise the adapter module and
%% its opaque handle are all the coordinator needs.
-opaque store() :: disabled
                 | #{backend := module(), handle := broker_storage:handle()}.

-type entry() :: {{Tenant :: binary(), Group :: binary()},
                  Topic :: binary(),
                  Partition :: integer(),
                  Offset :: integer(),
                  Meta :: binary()}.

%% @doc Open (recover-or-create) the offset log. Returns `{error, Reason}' when
%% persistence is enabled but the log cannot be opened: degrading to memory
%% would silently lose every offset on the next restart, which is exactly the
%% bug K-06 fixes.
-spec open() -> {ok, store()} | disabled | {error, term()}.
open() ->
    case application:get_env(broker_proto_kafka, offset_persistence, true) of
        false ->
            disabled;
        true ->
            do_open()
    end.

do_open() ->
    Backend = backend(),
    Config = storage_config(),
    %% Create first, then recover: a failed `recover/2' starts a supervisor child
    %% that dies with `{not_found, Id}', and OTP logs a crash report for it on
    %% every cold boot. `create/2' answers `already_exists' before starting a
    %% writer, so re-opening an existing log is quiet.
    case Backend:create(?OFFSET_PARTITION, Config) of
        {ok, Handle} ->
            {ok, #{backend => Backend, handle => Handle}};
        {error, {already_exists, _}} ->
            recover(Backend, Config);
        {error, Reason} ->
            {error, Reason}
    end.

recover(Backend, Config) ->
    case Backend:recover(?OFFSET_PARTITION, Config) of
        {ok, Handle, _Committed, _High} ->
            {ok, #{backend => Backend, handle => Handle}};
        {error, Reason} ->
            {error, Reason}
    end.

-spec close(store()) -> ok.
close(disabled) ->
    ok;
close(#{backend := Backend, handle := Handle}) ->
    try Backend:close(Handle) of
        _ -> ok
    catch
        _:_ -> ok
    end.

%% @doc Persist `Entries' before the caller mutates its in-memory map. `fsync'
%% is deliberate: OffsetCommit's whole contract is that an acknowledged offset
%% survives a crash. A failed append is reported, not swallowed, so the
%% coordinator can answer the client with an error instead of pretending.
-spec append(store(), [entry()]) -> ok | {error, term()}.
append(_Store, []) ->
    ok;
append(disabled, _Entries) ->
    ok;
append(#{backend := Backend, handle := Handle}, Entries) ->
    Msgs = [commit_message(Entry) || Entry <- Entries],
    case Backend:append(Handle, Msgs, fsync) of
        {ok, _Offsets} -> ok;
        {error, Reason} -> {error, Reason}
    end.

%% @doc Rebuild `#{{Tenant, Group}, Topic, Partition} => {Offset, Meta}' by
%% replaying the log. Later records for the same key overwrite earlier ones.
%% A `{delete, {Tenant, Group}}' tombstone (K-11 DeleteGroups) removes every key
%% of that group, so a deleted group does not come back on the next boot.
-spec replay(store()) -> map().
replay(disabled) ->
    #{};
replay(#{backend := Backend, handle := Handle}) ->
    replay(Backend, Handle, 0, #{}).

replay(Backend, Handle, From, Acc) ->
    case Backend:read_from(Handle, From, ?REPLAY_LIMIT) of
        {ok, [], _Next} ->
            Acc;
        {ok, Page, Next} when Next > From ->
            Acc1 = lists:foldl(fun({_StorageOffset, Msg}, A) ->
                                       apply_record(Msg, A)
                               end, Acc, Page),
            replay(Backend, Handle, Next, Acc1);
        {ok, _Page, _Next} ->
            %% A non-advancing page would loop forever; treat it as a read fault.
            error({offset_log_stalled, From});
        {error, Reason} ->
            error({offset_log_read_failed, Reason})
    end.

apply_record(#broker_message{payload = Payload}, Acc) ->
    case binary_to_term(Payload) of
        {delete, {Tenant, Group}} ->
            maps:filter(fun({{T, G}, _Topic, _Partition}, _V) ->
                                not (T =:= Tenant andalso G =:= Group)
                        end, Acc);
        {Key, Offset, Meta} ->
            Acc#{Key => {Offset, Meta}}
    end.

commit_message({{Tenant, _Group} = Group, Topic, Partition, Offset, Meta}) ->
    to_message(Tenant, term_to_binary({{Group, Topic, Partition}, Offset, Meta})).

to_message(Tenant, Payload) ->
    #broker_message{message_id = integer_to_binary(erlang:unique_integer([positive])),
                    tenant_id = Tenant,
                    destination = ?DESTINATION,
                    partition_id = 0,
                    payload = Payload,
                    payload_encoding = binary,
                    headers = #{},
                    proto_meta = #{},
                    persistence = durable,
                    reliability = fsync,
                    created_at = erlang:system_time(millisecond),
                    expires_at = undefined,
                    event = undefined}.

%% @doc Tombstone a whole group's committed offsets (K-11 DeleteGroups). The log
%% is append-only and shared by every group, so a per-group delete cannot unlink
%% records; appending `{delete, {Tenant, Group}}' and dropping the group's keys
%% at replay is the same last-write-wins merge the commit path already uses. It
%% is fsync'd like a commit: after an acknowledged DeleteGroups a restart must
%% not bring the offsets back.
-spec delete_group(store(), {Tenant :: binary(), Group :: binary()}) ->
          ok | {error, term()}.
delete_group(disabled, _Group) ->
    ok;
delete_group(#{backend := Backend, handle := Handle}, {Tenant, Group}) ->
    Msg = to_message(Tenant, term_to_binary({delete, {Tenant, Group}})),
    case Backend:append(Handle, [Msg], fsync) of
        {ok, _Offsets} -> ok;
        {error, Reason} -> {error, Reason}
    end.

backend() ->
    application:get_env(broker_storage, backend, broker_storage_wal).

storage_config() ->
    DataDir = application:get_env(broker_storage, data_dir, "data"),
    #{data_dir => filename:join(DataDir, "kafka_offsets"),
      wal => application:get_env(broker_storage, wal, #{})}.
