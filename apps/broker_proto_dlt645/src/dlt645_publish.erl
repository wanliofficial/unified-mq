%% @doc Map a decoded DL/T 645-2007 frame onto a `#broker_message{}' and publish
%% it through the broker kernel seam.
%%
%% Same shape as `coap_resource.erl' / `sl651_publish.erl' / `hj212_publish.erl'
%% / `dlt376_publish.erl': `broker_event:apply_policy/2' -> for each target
%% partition `broker_queue:append/3' -> `broker_subscription:dispatch/2'.
%% destination = `<prefix>/<addr-bcd-hex>' (display-order BCD address).
-module(dlt645_publish).
-export([publish/1, message/1, destination/1]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-spec destination(dlt645_codec:packet()) -> binary().
destination(Packet) ->
    Prefix = application:get_env(broker_proto_dlt645, destination_prefix,
                                 <<"dlt645">>),
    Addr = key_or_unknown(maps:get(addr_bcd, Packet, undefined)),
    <<Prefix/binary, "/", Addr/binary>>.

-spec message(dlt645_codec:packet()) -> #broker_message{}.
message(Packet) ->
    Control = maps:get(control, Packet, undefined),
    Meta = #{client => <<"dlt645">>,
             addr => maps:get(addr, Packet, undefined),
             addr_bcd => maps:get(addr_bcd, Packet, undefined),
             control => Control,
             func_code => func_code(Control),
             is_response => is_response(Control),
             abnormal => is_abnormal(Control),
             data_len => maps:get(data_len, Packet, undefined),
             checksum => maps:get(checksum, Packet, undefined),
             preamble_len => maps:get(preamble_len, Packet, undefined)},
    #broker_message{
        message_id = crypto:strong_rand_bytes(16),
        tenant_id = tenant(),
        destination = destination(Packet),
        partition_id = 0,
        payload = maps:get(data, Packet),
        payload_encoding = binary,
        headers = #{},
        proto_meta = Meta,
        persistence = durable,
        reliability = broker_queue:reliability(),
        created_at = erlang:system_time(millisecond),
        expires_at = undefined,
        event = undefined}.

-spec publish(dlt645_codec:packet()) -> ok | {error, term()}.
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
                         publisher = <<"dlt645">>,
                         reliability = Msg#broker_message.reliability},
        {ok, Routes} = broker_router_hash:route(
                         Msg#broker_message.destination, Ctx, Env),
        dispatch_partitions(Routes, Msg)
    catch
        Class:Reason:Stack ->
            logger:warning("dlt645 publish failed ~p:~p ~p",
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
    case application:get_env(broker_proto_dlt645, tenant_id, undefined) of
        undefined -> broker_security:default_tenant();
        T -> T
    end.

func_code(undefined) -> undefined;
func_code(Control) -> Control band 16#7F.

is_response(undefined) -> undefined;
is_response(Control) -> (Control band 16#80) =/= 0.

is_abnormal(undefined) -> undefined;
is_abnormal(Control) -> (Control band 16#C0) =:= 16#C0.

key_or_unknown(undefined) -> <<"unknown">>;
key_or_unknown(<<>>) -> <<"unknown">>;
key_or_unknown(Bin) -> hex_upper(Bin).

hex_upper(Bin) ->
    iolist_to_binary([io_lib:format("~2.16.0B", [B]) || <<B>> <= Bin]).