%% @doc Map a decoded DL/T 376.1 frame onto a `#broker_message{}' and publish it
%% through the broker kernel seam.
%%
%% Same shape as `coap_resource.erl' / `sl651_publish.erl' / `hj212_publish.erl':
%% `broker_event:apply_policy/2' -> for each target partition
%% `broker_queue:append/3' -> `broker_subscription:dispatch/2'.
%% destination = `<prefix>/<addr-hex>'.
-module(dlt376_publish).
-export([publish/1, message/1, destination/1]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-spec destination(dlt376_codec:packet()) -> binary().
destination(Packet) ->
    Prefix = application:get_env(broker_proto_dlt376, destination_prefix,
                                 <<"dlt376">>),
    Addr = key_or_unknown(maps:get(address, Packet, undefined)),
    <<Prefix/binary, "/", Addr/binary>>.

-spec message(dlt376_codec:packet()) -> #broker_message{}.
message(Packet) ->
    Meta = #{client => <<"dlt376">>,
             control => maps:get(control, Packet, undefined),
             a1 => maps:get(a1, Packet, undefined),
             a2 => maps:get(a2, Packet, undefined),
             a3 => maps:get(a3, Packet, undefined),
             address => maps:get(address, Packet, undefined),
             afn => maps:get(afn, Packet, undefined),
             seq => maps:get(seq, Packet, undefined),
             length => maps:get(length, Packet, undefined),
             length_flags => maps:get(length_flags, Packet, undefined),
             checksum => maps:get(checksum, Packet, undefined)},
    #broker_message{
        message_id = crypto:strong_rand_bytes(16),
        tenant_id = tenant(),
        destination = destination(Packet),
        partition_id = 0,
        payload = maps:get(user_data, Packet),
        payload_encoding = binary,
        headers = #{},
        proto_meta = Meta,
        persistence = durable,
        reliability = broker_queue:reliability(),
        created_at = erlang:system_time(millisecond),
        expires_at = undefined,
        event = undefined}.

-spec publish(dlt376_codec:packet()) -> ok | {error, term()}.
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
                         publisher = <<"dlt376">>,
                         reliability = Msg#broker_message.reliability},
        {ok, Routes} = broker_router_hash:route(
                         Msg#broker_message.destination, Ctx, Env),
        dispatch_partitions(Routes, Msg)
    catch
        Class:Reason:Stack ->
            logger:warning("dlt376 publish failed ~p:~p ~p",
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
    case application:get_env(broker_proto_dlt376, tenant_id, undefined) of
        undefined -> broker_security:default_tenant();
        T -> T
    end.

key_or_unknown(undefined) -> <<"unknown">>;
key_or_unknown(<<>>) -> <<"unknown">>;
key_or_unknown(Bin) -> hex_upper(Bin).

hex_upper(Bin) ->
    iolist_to_binary([io_lib:format("~2.16.0B", [B]) || <<B>> <= Bin]).