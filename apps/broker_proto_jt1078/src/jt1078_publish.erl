%% @doc Map an aggregated JT/T 1078 media blob onto a `#broker_message{}' and
%% publish it through the broker kernel seam.
%%
%% Same shape as `coap_resource.erl' / `jt808_publish.erl': `broker_event:apply_policy/2'
%% -> for each target partition `broker_queue:append/3' -> `broker_subscription:dispatch/2'.
%% destination = `<prefix>/<sim-hex>/<channel-hex>'. The payload is the opaque
%% media body (no RTP parsing, no transcoding).
-module(jt1078_publish).
-export([publish/1, message/1, destination/1, data_type_name/1,
         payload_type_name/1]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-spec destination(map()) -> binary().
destination(Blob) ->
    Prefix = application:get_env(broker_proto_jt1078, destination_prefix,
                                 <<"jt1078">>),
    Sim = maps:get(sim_hex, Blob, <<"unknown">>),
    Channel = maps:get(channel, Blob, 0),
    <<Prefix/binary, "/", Sim/binary, "/", (hex8(Channel))/binary>>.

-spec message(map()) -> #broker_message{}.
message(Blob) ->
    Pt = maps:get(payload_type, Blob, undefined),
    Dt = maps:get(data_type, Blob, undefined),
    Meta = #{client => <<"jt1078">>,
             sim => maps:get(sim, Blob, undefined),
             sim_hex => maps:get(sim_hex, Blob, undefined),
             channel => maps:get(channel, Blob, undefined),
             payload_type => Pt,
             payload_type_name => payload_type_name(Pt),
             data_type => Dt,
             data_type_name => data_type_name(Dt),
             stream_type => Pt,
             sn_first => maps:get(sn_first, Blob, undefined),
             sn_last => maps:get(sn_last, Blob, undefined),
             packet_count => maps:get(packet_count, Blob, undefined),
             bytes => maps:get(bytes, Blob, undefined),
             truncated => maps:get(truncated, Blob, false),
             frame_boundary => maps:get(frame_boundary, Blob, false),
             timestamp => maps:get(timestamp, Blob, undefined),
             last_iframe_interval =>
                 maps:get(last_iframe_interval, Blob, undefined),
             last_frame_interval =>
                 maps:get(last_frame_interval, Blob, undefined)},
    #broker_message{
        message_id = crypto:strong_rand_bytes(16),
        tenant_id = tenant(),
        destination = destination(Blob),
        partition_id = 0,
        payload = maps:get(body, Blob, <<>>),
        payload_encoding = binary,
        headers = #{},
        proto_meta = Meta,
        persistence = durable,
        reliability = broker_queue:reliability(),
        created_at = erlang:system_time(millisecond),
        expires_at = undefined,
        event = undefined}.

-spec publish(map()) -> ok | {error, term()}.
publish(Blob) ->
    Msg = message(Blob),
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} -> dispatch(Accepted);
        {error, Reason} -> {error, {event_policy, Reason}}
    end.

dispatch(Msg) ->
    try
        {ok, Env} = broker_router:env(),
        Ctx = #route_ctx{tenant_id = Msg#broker_message.tenant_id,
                         publisher = <<"jt1078">>,
                         reliability = Msg#broker_message.reliability},
        {ok, Routes} = broker_router_hash:route(
                         Msg#broker_message.destination, Ctx, Env),
        dispatch_partitions(Routes, Msg)
    catch
        Class:Reason:Stack ->
            logger:warning("jt1078 publish failed ~p:~p ~p",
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
    case application:get_env(broker_proto_jt1078, tenant_id, undefined) of
        undefined -> broker_security:default_tenant();
        T -> T
    end.

data_type_name(0) -> <<"video_i_frame">>;
data_type_name(1) -> <<"video_p_frame">>;
data_type_name(2) -> <<"video_b_frame">>;
data_type_name(3) -> <<"audio_frame">>;
data_type_name(4) -> <<"transparent_data">>;
data_type_name(_) -> undefined.

payload_type_name(98) -> <<"h264">>;
payload_type_name(99) -> <<"h265">>;
payload_type_name(100) -> <<"avs">>;
payload_type_name(101) -> <<"svac">>;
payload_type_name(6) -> <<"g711a">>;
payload_type_name(7) -> <<"g711u">>;
payload_type_name(8) -> <<"g726">>;
payload_type_name(9) -> <<"g729a">>;
payload_type_name(19) -> <<"aac">>;
payload_type_name(25) -> <<"mp3">>;
payload_type_name(26) -> <<"adpcm_a">>;
payload_type_name(_) -> undefined.

hex8(N) -> iolist_to_binary(io_lib:format("~2.16.0B", [N])).