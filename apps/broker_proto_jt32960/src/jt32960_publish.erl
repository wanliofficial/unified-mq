%% @doc Map a decoded GB/T 32960 packet onto a `#broker_message{}' and publish it
%% through the broker kernel seam.
%%
%% Same shape as `jt809_publish.erl' / `jt905_publish.erl':
%% `broker_event:apply_policy/2' -> for each target partition
%% `broker_queue:append/3' -> `broker_subscription:dispatch/2'.
%% destination = `<prefix>/<vin>/<msg-id-hex>'.
-module(jt32960_publish).
-export([publish/1, message/1, destination/1]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-spec destination(jt32960_codec:packet()) -> binary().
destination(Packet) ->
    Prefix = application:get_env(broker_proto_jt32960, destination_prefix,
                                 <<"jt32960">>),
    Vin = vin_or_unknown(maps:get(vin, Packet, undefined)),
    MsgId = maps:get(msg_id, Packet, 0),
    <<Prefix/binary, "/", Vin/binary, "/", (hex8(MsgId))/binary>>.

-spec message(jt32960_codec:packet()) -> #broker_message{}.
message(Packet) ->
    MsgId = maps:get(msg_id, Packet, undefined),
    VinRaw = maps:get(vin, Packet, <<>>),
    Meta = #{client => <<"jt32960">>,
             vin => jt32960_codec:trim_vin(VinRaw),
             msg_id => MsgId,
             msg_id_name => jt32960_codec:msg_id_name(MsgId),
             ask_id => maps:get(ask_id, Packet, undefined),
             encrypt_method => maps:get(encrypt_method, Packet, undefined),
             data_unit_length => maps:get(data_unit_length, Packet, undefined),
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

-spec publish(jt32960_codec:packet()) -> ok | {error, term()}.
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
                         publisher = <<"jt32960">>,
                         reliability = Msg#broker_message.reliability},
        {ok, Routes} = broker_router_hash:route(
                         Msg#broker_message.destination, Ctx, Env),
        dispatch_partitions(Routes, Msg)
    catch
        Class:Reason:Stack ->
            logger:warning("jt32960 publish failed ~p:~p ~p",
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
    case application:get_env(broker_proto_jt32960, tenant_id, undefined) of
        undefined -> broker_security:default_tenant();
        T -> T
    end.

vin_or_unknown(undefined) -> <<"unknown">>;
vin_or_unknown(<<>>) -> <<"unknown">>;
vin_or_unknown(Vin) ->
    case jt32960_codec:trim_vin(Vin) of
        <<>> -> <<"unknown">>;
        Trimmed -> Trimmed
    end.

hex8(N) -> iolist_to_binary(io_lib:format("~2.16.0B", [N])).
