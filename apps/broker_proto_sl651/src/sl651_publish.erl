%% @doc Map a decoded SL651 frame onto a `#broker_message{}' and publish it
%% through the broker kernel seam.
%%
%% Same shape as `coap_resource.erl': `broker_event:apply_policy/2' -> for each
%% target partition `broker_queue:append/3' -> `broker_subscription:dispatch/2'.
%% destination = `<prefix>/<station-hex>/<function-hex>'.
-module(sl651_publish).
-export([publish/1, message/1, destination/1]).

-include_lib("broker_core/include/broker_message.hrl").
-include_lib("broker_router/include/broker_router.hrl").

-spec destination(sl651_codec:frame()) -> binary().
destination(#{station := Station, function := Function}) ->
    Prefix = application:get_env(broker_proto_sl651, destination_prefix,
                                 <<"sl651">>),
    <<Prefix/binary, "/", (hex(Station))/binary, "/",
      (hex8(Function))/binary>>.

-spec message(sl651_codec:frame()) -> #broker_message{}.
message(Frame) ->
    #{station := Station, function := Function, direction := Direction,
      transmission := Transmission, packet := Packet, end_of_text := End,
      body := Body} = Frame,
    #broker_message{
        message_id = crypto:strong_rand_bytes(16),
        tenant_id = tenant(),
        destination = destination(Frame),
        partition_id = 0,
        payload = Body,
        payload_encoding = binary,
        headers = #{},
        proto_meta = #{client => <<"sl651">>,
                       station => Station,
                       function => Function,
                       function_name => sl651_codec:function_name(Function),
                       direction => Direction,
                       transmission => Transmission,
                       packet => Packet,
                       end_of_text => End},
        persistence = durable,
        reliability = broker_queue:reliability(),
        created_at = erlang:system_time(millisecond),
        expires_at = undefined,
        event = undefined}.

-spec publish(sl651_codec:frame()) -> ok | {error, term()}.
publish(Frame) ->
    Msg = message(Frame),
    case broker_event:apply_policy(Msg) of
        {ok, Accepted} -> dispatch(Accepted);
        {error, Reason} -> {error, {event_policy, Reason}}
    end.

dispatch(Msg) ->
    try
        {ok, Env} = broker_router:env(),
        Ctx = #route_ctx{tenant_id = Msg#broker_message.tenant_id,
                         publisher = <<"sl651">>,
                         reliability = Msg#broker_message.reliability},
        {ok, Routes} = broker_router_hash:route(
                         Msg#broker_message.destination, Ctx, Env),
        dispatch_partitions(Routes, Msg)
    catch
        Class:Reason:Stack ->
            logger:warning("sl651 publish failed ~p:~p ~p",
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
    case application:get_env(broker_proto_sl651, tenant_id, undefined) of
        undefined -> broker_security:default_tenant();
        T -> T
    end.

hex(Bin) -> << <<(hexchar(B bsr 4)), (hexchar(B band 16#0F))>> || <<B>> <= Bin >>.
hex8(N) -> <<(hexchar(N bsr 4)), (hexchar(N band 16#0F))>>.
hexchar(N) when N < 10 -> $0 + N;
hexchar(N) -> $A + N - 10.