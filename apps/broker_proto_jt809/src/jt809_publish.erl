%% @doc Map a decoded JT/T 809 packet onto a `#broker_message{}' and publish it
%% through the broker kernel seam.
%%
%% Same shape as `sl651_publish.erl' / `jt808_publish.erl':
%% `broker_event:apply_policy/2' -> for each target partition
%% `broker_queue:append/3' -> `broker_subscription:dispatch/2'.
%% destination = `<prefix>/<gnss-center-id-hex>/<business-type-hex>'.
-module(jt809_publish).
-export([publish/1, message/1, destination/1]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-spec destination(jt809_codec:packet()) -> binary().
destination(Packet) ->
    Prefix = application:get_env(broker_proto_jt809, destination_prefix,
                                 <<"jt809">>),
    Gin = hex32(maps:get(gnss_center_id, Packet, 0)),
    BizType = hex16(maps:get(business_type, Packet, 0)),
    <<Prefix/binary, "/", Gin/binary, "/", BizType/binary>>.

-spec message(jt809_codec:packet()) -> #broker_message{}.
message(Packet) ->
    BizType = maps:get(business_type, Packet, undefined),
    Body = maps:get(body, Packet, <<>>),
    Meta0 = #{client => <<"jt809">>,
              msg_sn => maps:get(msg_sn, Packet, undefined),
              business_type => BizType,
              business_type_name => business_type_name(BizType),
              gnss_center_id => maps:get(gnss_center_id, Packet, undefined),
              version => maps:get(version, Packet, undefined),
              encrypt_flag => maps:get(encrypt_flag, Packet, undefined),
              encrypt_key => maps:get(encrypt_key, Packet, undefined),
              version2019 => maps:get(version2019, Packet, undefined),
              time => maps:get(time, Packet, undefined),
              body_len => maps:get(body_len, Packet, undefined),
              checksum => maps:get(checksum, Packet, undefined)},
    Meta = maps:merge(Meta0, jt809_codec:body_meta(BizType, Body)),
    #broker_message{
        message_id = crypto:strong_rand_bytes(16),
        tenant_id = tenant(),
        destination = destination(Packet),
        partition_id = 0,
        payload = Body,
        payload_encoding = binary,
        headers = #{},
        proto_meta = Meta,
        persistence = durable,
        reliability = broker_queue:reliability(),
        created_at = erlang:system_time(millisecond),
        expires_at = undefined,
        event = undefined}.

-spec publish(jt809_codec:packet()) -> ok | {error, term()}.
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
                         publisher = <<"jt809">>,
                         reliability = Msg#broker_message.reliability},
        {ok, Routes} = broker_router_hash:route(
                         Msg#broker_message.destination, Ctx, Env),
        dispatch_partitions(Routes, Msg)
    catch
        Class:Reason:Stack ->
            logger:warning("jt809 publish failed ~p:~p ~p",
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
    case application:get_env(broker_proto_jt809, tenant_id, undefined) of
        undefined -> broker_security:default_tenant();
        T -> T
    end.

business_type_name(16#1001) -> <<"up_connect_req">>;
business_type_name(16#1002) -> <<"up_connect_rsp">>;
business_type_name(16#1003) -> <<"up_disconnect_req">>;
business_type_name(16#1004) -> <<"up_disconnect_rsp">>;
business_type_name(16#1005) -> <<"up_linktest_req">>;
business_type_name(16#1006) -> <<"up_linktest_rsp">>;
business_type_name(16#1007) -> <<"up_disconnect_inform">>;
business_type_name(16#1008) -> <<"up_closelink_inform">>;
business_type_name(16#9001) -> <<"down_connect_req">>;
business_type_name(16#9002) -> <<"down_connect_rsp">>;
business_type_name(16#9003) -> <<"down_disconnect_req">>;
business_type_name(16#9004) -> <<"down_disconnect_rsp">>;
business_type_name(16#9005) -> <<"down_linktest_req">>;
business_type_name(16#9006) -> <<"down_linktest_rsp">>;
business_type_name(16#9007) -> <<"down_disconnect_inform">>;
business_type_name(16#9008) -> <<"down_closelink_inform">>;
business_type_name(16#1200) -> <<"up_exg_msg">>;
business_type_name(16#9200) -> <<"down_exg_msg">>;
business_type_name(16#1300) -> <<"up_platform_msg">>;
business_type_name(16#9300) -> <<"down_platform_msg">>;
business_type_name(16#1400) -> <<"up_warn_msg">>;
business_type_name(16#9400) -> <<"down_warn_msg">>;
business_type_name(16#1500) -> <<"up_platform_msg_req">>;
business_type_name(16#9500) -> <<"down_platform_msg_req">>;
business_type_name(16#1600) -> <<"up_pass_msg">>;
business_type_name(16#9600) -> <<"down_pass_msg">>;
business_type_name(16#9101) -> <<"down_total_recv_back_msg">>;
business_type_name(_) -> undefined.

hex32(N) -> iolist_to_binary(io_lib:format("~8.16.0B", [N])).
hex16(N) -> iolist_to_binary(io_lib:format("~4.16.0B", [N])).
