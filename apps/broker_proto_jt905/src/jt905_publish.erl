%% @doc Map a decoded JT/T 905 packet onto a `#broker_message{}' and publish it
%% through the broker kernel seam.
%% destination = `<prefix>/<isu-hex>/<msg-id-hex>'.
-module(jt905_publish).
-export([publish/1, message/1, destination/1]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-spec destination(jt905_codec:packet()) -> binary().
destination(Packet) ->
    Prefix = application:get_env(broker_proto_jt905, destination_prefix,
                                 <<"jt905">>),
    Isu = key_or_unknown(maps:get(isu, Packet, undefined)),
    MsgId = maps:get(msg_id, Packet, 0),
    <<Prefix/binary, "/", Isu/binary, "/", (hex16(MsgId))/binary>>.

-spec message(jt905_codec:packet()) -> #broker_message{}.
message(Packet) ->
    MsgId = maps:get(msg_id, Packet, undefined),
    Meta = #{client => <<"jt905">>,
             isu => maps:get(isu, Packet, undefined),
             isu_hex => key_or_unknown(maps:get(isu, Packet, undefined)),
             msg_id => MsgId,
             msg_id_name => jt905_codec:msg_id_name(MsgId),
             msg_num => maps:get(msg_num, Packet, undefined),
             body_len => maps:get(body_len, Packet, undefined),
             checksum => maps:get(checksum, Packet, undefined)},
    #broker_message{
        message_id = crypto:strong_rand_bytes(16),
        tenant_id = tenant(),
        destination = destination(Packet),
        partition_id = 0,
        payload = maps:get(body, Packet),
        payload_encoding = binary,
        headers = #{},
        proto_meta = Meta,
        persistence = durable,
        reliability = broker_queue:reliability(),
        created_at = erlang:system_time(millisecond),
        expires_at = undefined,
        event = undefined}.

-spec publish(jt905_codec:packet()) -> ok | {error, term()}.
publish(Packet) ->
    Msg = message(Packet),
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} -> dispatch(Accepted);
        {error, Reason} -> {error, {event_policy, Reason}}
    end.

dispatch(Msg) ->
    try
        {ok, Env} = broker_router:env(),
        Ctx = #route_ctx{tenant_id = Msg#broker_message.tenant_id,
                         publisher = <<"jt905">>,
                         reliability = Msg#broker_message.reliability},
        {ok, Routes} = broker_router_hash:route(
                         Msg#broker_message.destination, Ctx, Env),
        dispatch_partitions(Routes, Msg)
    catch
        Class:Reason:Stack ->
            logger:warning("jt905 publish failed ~p:~p ~p",
                           [Class, Reason, Stack]),
            {error, {crash, Reason}}
    end.

dispatch_partitions([], _Msg) -> ok;
dispatch_partitions([{Partition, Refs} | Rest], Msg0) ->
    Msg = Msg0#broker_message{partition_id = Partition},
    case broker_queue:append(Partition, Msg, Msg#broker_message.reliability) of
        {ok, Offset} ->
            _ = try broker_subscription:dispatch(Refs, {Partition, Offset, Msg})
                catch _:_ -> ok
                end,
            dispatch_partitions(Rest, Msg0);
        {error, Reason} ->
            {error, {append, Reason}}
    end.

tenant() ->
    case application:get_env(broker_proto_jt905, tenant_id, undefined) of
        undefined -> broker_security:default_tenant();
        T -> T
    end.

key_or_unknown(undefined) -> <<"unknown">>;
key_or_unknown(<<>>) -> <<"unknown">>;
key_or_unknown(Bin) -> hex_upper(Bin).

hex_upper(Bin) ->
    iolist_to_binary([io_lib:format("~2.16.0B", [B]) || <<B>> <= Bin]).

hex16(N) -> iolist_to_binary(io_lib:format("~4.16.0B", [N])).
