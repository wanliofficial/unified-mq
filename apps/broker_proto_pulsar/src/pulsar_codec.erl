%% @doc Pulsar binary protocol codec (S5, ADR-006).
%%
%% Pulsar speaks protobuf-lite inside a length-prefixed frame:
%%
%%   [total_size:32][command_size:32][BaseCommand][payload?]
%%
%% and a payload is `[16#0e01:16][crc32c:32][metadata_size:32][MessageMetadata][payload]'.
%% This module implements exactly the messages the official Java client needs
%% for connect / lookup / produce / consume / ack / flow; unknown fields are
%% skipped on decode, and everything this adapter emits is a subset of
%% `PulsarApi.proto'. The scope and its limits are documented in
%% `docs/protocol-compatibility.md' §4.9.
-module(pulsar_codec).

-export([decode_frame/1, decode_complete_frame/1, decode_payload/1, max_frame_size/0, encode_payload_frame/3,
         encode_connected/2, encode_partitioned_metadata_response/2,
         encode_lookup_response/3, encode_producer_success/3,
         encode_send_receipt/4, encode_success/1, encode_error/3,
         encode_close_consumer/2,
         encode_message/4, encode_pong/0,
         encode_last_message_id_response/2, encode_ack_response/2,
         encode_ack_response_error/4,
         encode_message_metadata/1, decode_message_metadata/1,
         decode_single_metadata/1, crc32c/1, message_id/1]).

%% BaseCommand.Type values.
-define(CONNECT, 2).
-define(CONNECTED, 3).
-define(SUBSCRIBE, 4).
-define(PRODUCER, 5).
-define(SEND, 6).
-define(SEND_RECEIPT, 7).
-define(MESSAGE, 9).
-define(ACK, 10).
-define(FLOW, 11).
-define(UNSUBSCRIBE, 12).
-define(SUCCESS, 13).
-define(ERROR, 14).
-define(CLOSE_PRODUCER, 15).
-define(CLOSE_CONSUMER, 16).
-define(PRODUCER_SUCCESS, 17).
-define(PING, 18).
-define(PONG, 19).
-define(REDELIVER_UNACKNOWLEDGED_MESSAGES, 20).
-define(PARTITIONED_METADATA, 21).
-define(PARTITIONED_METADATA_RESPONSE, 22).
-define(LOOKUP, 23).
-define(LOOKUP_RESPONSE, 24).
-define(SEEK, 28).
-define(GET_LAST_MESSAGE_ID, 29).
-define(GET_LAST_MESSAGE_ID_RESPONSE, 30).
-define(ACK_RESPONSE, 38).

-define(MAGIC, 16#0e01).
-define(MAX_FRAME_SIZE, 5 * 1024 * 1024).
-define(MAX_MESSAGE_SIZE, ?MAX_FRAME_SIZE).

%%%_* Frames ---------------------------------------------------------------

%% @doc Split one frame body (the transport already removed the outer
%% `total_size'). Returns the decoded command plus the payload section, which
%% is empty for every command except `SEND'. Command sizes are bounded by the
%% exported `MAX_FRAME_SIZE/0' (5 MiB); zero, oversized, and malformed commands
%% return `{error, Reason}'. Only a complete size prefix whose command bytes
%% have not all arrived returns `more'.
-spec decode_frame(binary()) ->
    {ok, map(), binary()} | more | {error, term()}.
-spec max_frame_size() -> pos_integer().
max_frame_size() -> ?MAX_FRAME_SIZE.

decode_frame(Frame) when is_binary(Frame), byte_size(Frame) < 4 ->
    more;
decode_frame(<<CmdSize:32/unsigned, Rest/binary>>)
  when CmdSize > 0, CmdSize =< ?MAX_FRAME_SIZE ->
    if
        byte_size(Rest) < CmdSize ->
            more;
        true ->
            <<Cmd:CmdSize/binary, Tail/binary>> = Rest,
            case command(Cmd) of
                {ok, Decoded} ->
                    case allows_payload(Decoded, Tail) of
                        true -> {ok, Decoded, Tail};
                        false -> {error, {unexpected_payload, maps:get(type, Decoded)}}
                    end;
                {error, _} = Error -> Error
            end
    end;
decode_frame(<<CmdSize:32/unsigned, _Rest/binary>>) ->
    {error, {invalid_command_size, CmdSize}}.

decode_complete_frame(Frame) ->
    case decode_frame(Frame) of
        more -> {error, truncated_frame};
        Other -> Other
    end.

allows_payload(#{type := send}, _Tail) -> true;
allows_payload(#{type := message}, _Tail) -> true;
allows_payload(_Decoded, <<>>) -> true;
allows_payload(_Decoded, _Tail) -> false.

command(Fields) ->
    case decode_fields(Fields) of
        {ok, F} ->
            case maps:get(1, F, []) of
                [Type] when is_integer(Type), Type >= 0 ->
                    nested_command(Type, F);
                _ -> {error, {invalid_wire_type, 1}}
            end;
        {error, _} = Error -> Error
    end.

nested_command(?CONNECT, F) -> nested_typed(2, connect_schema(), F, fun connect/1);
nested_command(?CONNECTED, F) -> nested_typed(3, connected_schema(), F, fun connected/1);
nested_command(?SUBSCRIBE, F) -> nested_typed(4, subscribe_schema(), F, fun subscribe/1);
nested_command(?PRODUCER, F) -> nested_typed(5, producer_schema(), F, fun producer/1);
nested_command(?SEND, F) -> nested_typed(6, send_schema(), F, fun send/1);
nested_command(?SEND_RECEIPT, F) ->
    nested_typed(7, send_receipt_schema(), F, fun send_receipt/1);
nested_command(?MESSAGE, F) -> nested_typed(9, message_schema(), F, fun message/1);
nested_command(?ACK, F) -> nested_typed(10, ack_schema(), F, fun ack/1);
nested_command(?FLOW, F) -> nested_typed(11, flow_schema(), F, fun flow/1);
nested_command(?UNSUBSCRIBE, F) ->
    nested_typed(12, unsubscribe_schema(), F, fun unsubscribe/1);
nested_command(?SUCCESS, F) -> nested_typed(13, success_schema(), F, fun success/1);
nested_command(?ERROR, F) -> nested_typed(14, error_schema(), F, fun error_reply/1);
nested_command(?CLOSE_PRODUCER, F) ->
    nested_typed(15, close_producer_schema(), F, fun close_producer/1);
nested_command(?CLOSE_CONSUMER, F) ->
    nested_typed(16, close_consumer_schema(), F, fun close_consumer/1);
nested_command(?PRODUCER_SUCCESS, F) ->
    nested_typed(17, producer_success_schema(), F, fun producer_success/1);
nested_command(?PING, _F) -> {ok, #{type => ping}};
nested_command(?PONG, _F) -> {ok, #{type => pong}};
nested_command(?REDELIVER_UNACKNOWLEDGED_MESSAGES, F) ->
    nested_typed(20, negative_ack_schema(), F, fun negative_ack/1);
nested_command(?PARTITIONED_METADATA, F) ->
    nested_typed(21, partition_metadata_schema(), F, fun partition_metadata/1);
nested_command(?PARTITIONED_METADATA_RESPONSE, F) ->
    nested_typed(22, partitioned_metadata_response_schema(), F,
                 fun partitioned_metadata_response/1);
nested_command(?LOOKUP, F) -> nested_typed(23, lookup_schema(), F, fun lookup/1);
nested_command(?LOOKUP_RESPONSE, F) ->
    nested_typed(24, lookup_response_schema(), F, fun lookup_response/1);
nested_command(?SEEK, F) -> nested_typed(28, seek_schema(), F, fun seek/1);
nested_command(?GET_LAST_MESSAGE_ID, F) ->
    nested_typed(29, get_last_message_id_schema(), F, fun get_last_message_id/1);
nested_command(?GET_LAST_MESSAGE_ID_RESPONSE, F) ->
    nested_typed(30, last_message_id_response_schema(), F, fun last_message_id_response/1);
nested_command(?ACK_RESPONSE, F) ->
    nested_typed(38, ack_response_schema(), F, fun ack_response/1);
nested_command(Other, _F) -> {ok, #{type => {unknown, Other}}}.

nested_typed(Field, Schema, Fields, Decoder) ->
    case maps:find(Field, Fields) of
        error -> typed(Schema, Fields, Decoder);
        {ok, [Bin]} when is_binary(Bin) ->
            case decode_fields(Bin) of
                {ok, Nested} -> typed(Schema, Nested, Decoder);
                {error, _} = Error -> Error
            end;
        {ok, _} -> {error, {invalid_wire_type, Field}}
    end.

typed(Schema, Fields, Decoder) ->
    case validate_fields(Fields, Schema) of
        ok ->
            case Decoder(Fields) of
                {ok, _} = Ok -> Ok;
                {error, _} = Error -> Error;
                Value -> {ok, Value}
            end;
        {error, _} = Error -> Error
    end.

connect_schema() -> {[2, 4], [1, 3, 5]}.
connected_schema() -> {[2, 3, 4], [1]}.
subscribe_schema() ->
    {[3, 4, 5, 7, 8, 11, 13, 14, 15],
     [1, 2, 6, 9, 10, 12, 16]}.
producer_schema() -> {[2, 3], [1, 4]}.
send_schema() -> {[1, 2, 3, 4, 5, 6], []}.
send_receipt_schema() -> {[1, 2, 4], [3]}.
message_schema() -> {[1, 3], [2]}.
ack_schema() -> {[1, 2, 4, 8], [3]}.
flow_schema() -> {[1, 2], []}.
unsubscribe_schema() -> {[1, 2], []}.
success_schema() -> {[1], []}.
error_schema() -> {[1, 2], [3]}.
close_producer_schema() -> {[1, 2], []}.
close_consumer_schema() -> {[1, 2], []}.
producer_success_schema() -> {[1, 3], [2, 4]}.
negative_ack_schema() -> {[1], [2]}.
partition_metadata_schema() -> {[2], [1, 3]}.
partitioned_metadata_response_schema() -> {[1, 2, 3], []}.
lookup_schema() -> {[2, 3], [1]}.
lookup_response_schema() -> {[3, 4, 5, 7, 8], [1, 2, 6]}.
seek_schema() -> {[1, 2], [3]}.
get_last_message_id_schema() -> {[1, 2], []}.
last_message_id_response_schema() -> {[2, 3], [1]}.
ack_response_schema() -> {[1, 3, 4, 6], [2, 5]}.
message_metadata_schema() -> {[2, 3, 8, 9, 11, 12, 17, 25], [1, 4, 6, 18]}.
single_metadata_schema() -> {[3, 5, 6, 8, 9], [1, 2, 7]}.
key_value_schema() -> {[], [1, 2]}.
message_id_schema() -> {[1, 2, 3, 4], []}.

%%%_* Server-side decoders (client direction, used by the CT client) --------

connected(F) ->
    #{type => connected,
      server_version => get_str(1, F, <<>>),
      protocol_version => get_int(2, F, 0),
      max_message_size => get_int(3, F, 0)}.

%% SendReceipt.message_id is field 3 (field 2 is the sequence id).
send_receipt(F) ->
    case message_id_at(3, F) of
        {error, _} = Error -> Error;
        EntryId ->
            {ok, #{type => send_receipt,
                   producer_id => get_int(1, F, 0),
                   sequence_id => get_int(2, F, 0),
                   message_id => EntryId,
                   highest_sequence_id => get_int(4, F, 0)}}
    end.

%% MessageIdData sits directly in field 2 of both Message and
%% GetLastMessageIdResponse.
message(F) ->
    case message_id_at(2, F) of
        {error, _} = Error -> Error;
        EntryId ->
            #{type => message,
              consumer_id => get_int(1, F, 0),
              message_id => EntryId,
              redelivery_count => get_int(3, F, 0)}
    end.

success(F) ->
    #{type => success, request_id => get_int(1, F, 0)}.

error_reply(F) ->
    #{type => error,
      request_id => get_int(1, F, 0),
      error => get_int(2, F, 0),
      message => get_str(3, F, <<>>)}.

producer_success(F) ->
    #{type => producer_success,
      request_id => get_int(1, F, 0),
      producer_name => get_str(2, F, <<>>),
      last_sequence_id => case opt_int(3, F) of
                              undefined -> -1;
                              Value -> signed64(Value)
                          end}.

partitioned_metadata_response(F) ->
    #{type => partitioned_metadata_response,
      partitions => get_int(1, F, 0),
      request_id => get_int(2, F, 0),
      error => get_int(3, F, 0)}.

lookup_response(F) ->
    #{type => lookup_response,
      broker_url => get_str(1, F, <<>>),
      response => get_int(3, F, 0),
      request_id => get_int(4, F, 0),
      authoritative => get_int(5, F, 0) =/= 0,
      proxy_through_service_url => get_int(8, F, 0) =/= 0}.

last_message_id_response(F) ->
    case message_id_at(1, F) of
        {error, _} = Error -> Error;
        EntryId ->
            {ok, #{type => last_message_id_response,
                   request_id => get_int(2, F, 0),
                   message_id => EntryId}}
    end.

ack_response(F) ->
    Base = #{type => ack_response,
             consumer_id => get_int(1, F, 0),
             request_id => get_int(6, F, 0)},
    case opt_int(4, F) of
        undefined -> Base;
        Code -> Base#{error => Code, message => get_str(5, F, <<>>)}
    end.

%% Read a nested MessageIdData found under `Field' and return its entry id.
message_id_at(Field, F) ->
    case get_bin(Field, F, <<>>) of
        Bin when is_binary(Bin), Bin =/= <<>> ->
            case message_id_fields(Bin) of
                {ok, {_LedgerId, EntryId}} -> EntryId;
                {error, _} = Error -> Error
            end;
        _ ->
            -1
    end.

connect(F) ->
    #{type => connect,
      client_version => get_str(1, F, <<>>),
      protocol_version => get_int(4, F, 0),
      auth_method_name => get_str(5, F, <<>>),
      auth_data => get_bin(3, F, <<>>)}.

subscribe(F) ->
    #{type => subscribe,
      topic => get_str(1, F, <<>>),
      subscription => get_str(2, F, <<>>),
      sub_type => sub_type(get_int(3, F, 0)),
      consumer_id => get_int(4, F, 0),
      request_id => get_int(5, F, 0),
      consumer_name => get_str(6, F, <<>>),
      durable => get_int(8, F, 1) =/= 0,
      initial_position => case get_int(13, F, 0) of 1 -> earliest; _ -> latest end}.

sub_type(0) -> exclusive;
sub_type(1) -> shared;
sub_type(2) -> failover;
sub_type(3) -> key_shared;
sub_type(_) -> exclusive.

producer(F) ->
    #{type => producer,
      topic => get_str(1, F, <<>>),
      producer_id => get_int(2, F, 0),
      request_id => get_int(3, F, 0),
      producer_name => get_str(4, F, <<>>)}.

send(F) ->
    #{type => send,
      producer_id => get_int(1, F, 0),
      sequence_id => get_int(2, F, 0),
      num_messages => get_int(3, F, 1),
      highest_sequence_id => get_int(6, F, 0)}.

ack(F) ->
    case message_id_list(3, F) of
        {error, _} = Error -> Error;
        {ok, Ids} ->
            {ok, #{type => ack,
                   consumer_id => get_int(1, F, 0),
                   ack_type => case get_int(2, F, 0) of
                                  1 -> cumulative;
                                  _ -> individual
                              end,
                   message_ids => Ids,
                   request_id => get_int(8, F, 0)}}
    end.

flow(F) ->
    #{type => flow,
      consumer_id => get_int(1, F, 0),
      permits => get_int(2, F, 0)}.

negative_ack(F) ->
    case message_id_list(2, F) of
        {error, _} = Error -> Error;
        {ok, Ids} ->
            {ok, #{type => negative_ack,
                   consumer_id => get_int(1, F, 0),
                   message_ids => Ids}}
    end.

unsubscribe(F) ->
    #{type => unsubscribe,
      consumer_id => get_int(1, F, 0),
      request_id => get_int(2, F, 0)}.

close_producer(F) ->
    #{type => close_producer,
      producer_id => get_int(1, F, 0),
      request_id => get_int(2, F, 0)}.

close_consumer(F) ->
    #{type => close_consumer,
      consumer_id => get_int(1, F, 0),
      request_id => get_int(2, F, 0)}.

partition_metadata(F) ->
    #{type => partitioned_metadata,
      topic => get_str(1, F, <<>>),
      request_id => get_int(2, F, 0)}.

lookup(F) ->
    #{type => lookup,
      topic => get_str(1, F, <<>>),
      request_id => get_int(2, F, 0),
      authoritative => get_int(3, F, 0) =/= 0}.

seek(F) ->
    case get_bin(3, F, <<>>) of
        <<>> ->
            {ok, #{type => seek, consumer_id => get_int(1, F, 0),
                   request_id => get_int(2, F, 0), message_id => {-1, -1}}};
        Bin ->
            case message_id_fields(Bin) of
                {error, _} = Error -> Error;
                {ok, {LedgerId, EntryId}} ->
                    {ok, #{type => seek, consumer_id => get_int(1, F, 0),
                           request_id => get_int(2, F, 0),
                           message_id => {LedgerId, EntryId}}}
            end
    end.

get_last_message_id(F) ->
    #{type => get_last_message_id,
      consumer_id => get_int(1, F, 0),
      request_id => get_int(2, F, 0)}.

message_id_fields(Bin) ->
    case decode_fields(Bin) of
        {ok, F} ->
            case validate_fields(F, message_id_schema()) of
                ok -> {ok, {signed64(get_int(1, F, 0)), signed64(get_int(2, F, 0))}};
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end.

message_id_list(Field, F) ->
    message_id_list_items(repeated(Field, F), []).

message_id_list_items([], Acc) ->
    {ok, lists:reverse(Acc)};
message_id_list_items([Bin | Rest], Acc) ->
    case message_id_fields(Bin) of
        {ok, Id} -> message_id_list_items(Rest, [Id | Acc]);
        {error, _} = Error -> Error
    end.

%% Protobuf encodes negative int64 as a 10-byte two's-complement varint.
%% `MessageId.earliest'/`latest' use ledgerId = entryId = -1, so reinterpret
%% the top half of the uint64 range as negative.
signed64(V) when V >= 16#8000000000000000 -> V - 16#10000000000000000;
signed64(V) -> V.

%% @doc Decode the payload section of a SEND/MESSAGE frame.
-spec decode_payload(binary()) -> {ok, map(), binary()} | {error, term()}.
decode_payload(<<>>) ->
    {error, missing_payload};
decode_payload(<<?MAGIC:16/unsigned, Crc:32/unsigned, Rest/binary>>) ->
    case split_metadata(Rest) of
        {ok, MetaSize, Meta, Payload} ->
            Checked = <<MetaSize:32/unsigned, Meta/binary, Payload/binary>>,
            case crc32c(Checked) of
                Crc ->
                    case decode_message_metadata(Meta) of
                        {ok, Decoded} -> {ok, Decoded, Payload};
                        {error, _} = Error -> Error
                    end;
                _ ->
                    {error, checksum_mismatch}
            end;
        {error, _} = Error ->
            Error
    end;
decode_payload(<<MetaSize:32/unsigned, Tail/binary>>) ->
    %% No magic: a pre-v6 client sends metadata directly, without a checksum.
    case split_metadata(<<MetaSize:32/unsigned, Tail/binary>>) of
        {ok, _Size, Meta, Payload} ->
            case decode_message_metadata(Meta) of
                {ok, Decoded} -> {ok, Decoded, Payload};
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end;
decode_payload(_) ->
    {error, unsupported_payload}.

split_metadata(<<MetaSize:32/unsigned, Tail/binary>>)
  when MetaSize =< ?MAX_FRAME_SIZE ->
    case byte_size(Tail) >= MetaSize of
        true ->
            <<Meta:MetaSize/binary, Payload/binary>> = Tail,
            {ok, MetaSize, Meta, Payload};
        false ->
            {error, truncated_metadata}
    end;
split_metadata(<<MetaSize:32/unsigned, _Tail/binary>>) ->
    {error, {invalid_metadata_size, MetaSize}};
split_metadata(_) ->
    {error, truncated_metadata}.

%% @doc Build a command plus its checksummed payload section.
-spec encode_payload_frame(iodata(), iodata(), binary()) -> binary().
encode_payload_frame(Command, Metadata, Payload) ->
    Cmd = iolist_to_binary(Command),
    Meta = iolist_to_binary(Metadata),
    Checked = <<(byte_size(Meta)):32/signed, Meta/binary, Payload/binary>>,
    iolist_to_binary([<<(byte_size(Cmd)):32/signed>>, Cmd,
                      <<?MAGIC:16/unsigned, (crc32c(Checked)):32/unsigned>>,
                      Checked]).

%%%_* Server commands ------------------------------------------------------

%% The transport socket uses `{packet, 4}', so it writes the outer
%% `total_size' prefix itself; a simple command's body still has to start
%% with its own `command_size'. `encode_payload_frame/3' adds that prefix for
%% SEND/MESSAGE, and `frame/2' adds it for every other command.
frame(Type, Fields) ->
    Cmd = base(Type, Fields),
    [<<(byte_size(Cmd)):32/signed>>, Cmd].

encode_connected(ServerVersion, ProtocolVersion) ->
    frame(?CONNECTED,
          enc_msg(3, [enc_str(1, ServerVersion),
                      enc_varint(2, ProtocolVersion),
                      enc_varint(3, ?MAX_MESSAGE_SIZE)])).

encode_partitioned_metadata_response(RequestId, Partitions) ->
    frame(?PARTITIONED_METADATA_RESPONSE,
          enc_msg(22, [enc_varint(1, Partitions),
                       enc_varint(2, RequestId),
                       enc_varint(3, 0)])).             % Success

encode_lookup_response(RequestId, Url, Authoritative) ->
    frame(?LOOKUP_RESPONSE,
          enc_msg(24, [enc_str(1, Url),
                       enc_varint(3, 1),                 % Connect
                       enc_varint(4, RequestId),
                       enc_bool(5, Authoritative),
                       enc_bool(8, false)])).            % direct broker connection

encode_producer_success(RequestId, Name, LastSequenceId) ->
    %% pulsar-client 3.3.1 treats `schema_version` (field 4) as required on
    %% decode, so always emit it (empty = "no schema").
    frame(?PRODUCER_SUCCESS,
          enc_msg(17, [enc_varint(1, RequestId),
                       enc_str(2, Name),
                       enc_varint(3, LastSequenceId),
                       enc_str(4, <<>>)])).

encode_send_receipt(ProducerId, SequenceId, EntryId, HighestSequenceId) ->
    frame(?SEND_RECEIPT,
          enc_msg(7, [enc_varint(1, ProducerId),
                      enc_varint(2, SequenceId),
                      enc_msg(3, message_id(EntryId)),
                      enc_varint(4, HighestSequenceId)])).

encode_success(RequestId) ->
    frame(?SUCCESS, enc_msg(13, [enc_varint(1, RequestId)])).

encode_error(RequestId, Code, Message) ->
    frame(?ERROR, enc_msg(14, [enc_varint(1, RequestId),
                               enc_varint(2, Code),
                               enc_str(3, Message)])).

%% @doc Broker-initiated consumer close (Pulsar `CommandCloseConsumer', type
%% 16). The server sends this after a successful SEEK: the client drops the
%% consumer and resubscribes from the seeked position. The command is exactly
%% `consumer_id' (1) + `request_id' (2); unlike `CommandCloseProducer' it has
%% no assigned-broker URL field, so the client reconnects here.
encode_close_consumer(ConsumerId, RequestId) ->
    frame(?CLOSE_CONSUMER,
          enc_msg(16, [enc_varint(1, ConsumerId),
                       enc_varint(2, RequestId)])).

encode_message(ConsumerId, EntryId, RedeliveryCount, Payload) ->
    B = base(?MESSAGE,
             enc_msg(9, [enc_varint(1, ConsumerId),
                         enc_msg(2, message_id(EntryId)),
                         enc_varint(3, RedeliveryCount)])),
    {B, Payload}.

encode_pong() ->
    frame(?PONG, enc_msg(19, [])).

encode_last_message_id_response(RequestId, EntryId) ->
    frame(?GET_LAST_MESSAGE_ID_RESPONSE,
          enc_msg(30, [enc_msg(1, message_id(EntryId)),
                       enc_varint(2, RequestId)])).

encode_ack_response(ConsumerId, RequestId) ->
    frame(?ACK_RESPONSE,
          enc_msg(38, [enc_varint(1, ConsumerId),
                       enc_varint(6, RequestId)])).

encode_ack_response_error(ConsumerId, RequestId, Code, Message) ->
    frame(?ACK_RESPONSE,
          enc_msg(38, [enc_varint(1, ConsumerId),
                       enc_varint(4, Code),
                       enc_str(5, Message),
                       enc_varint(6, RequestId)])).

message_id(EntryId) ->
    [enc_varint(1, 1),                              % ledgerId
     enc_varint(2, EntryId),
     enc_varint(3, -1)].                            % partition

%%%_* Message metadata -----------------------------------------------------

encode_message_metadata(Meta) ->
    Properties = maps:get(properties, Meta, []),
    [enc_str(1, maps:get(producer_name, Meta, <<"unified-mq">>)),
     enc_varint(2, maps:get(sequence_id, Meta, 0)),
     enc_varint(3, maps:get(publish_time, Meta, 0)),
     [enc_msg(4, key_value(K, V)) || {K, V} <- Properties],
     enc_opt_str(6, maps:get(partition_key, Meta, undefined)),
     enc_opt_bool(17, maps:get(partition_key_b64_encoded, Meta, undefined)),
     enc_varint(8, maps:get(compression, Meta, 0)),
     enc_varint(9, maps:get(uncompressed_size, Meta, 0)),
     enc_opt_int(11, maps:get(num_messages_in_batch, Meta, undefined)),
     enc_opt_int(12, maps:get(event_time, Meta, undefined)),
     enc_opt_bin(18, maps:get(ordering_key, Meta, undefined)),
     enc_opt_bool(25, maps:get(null_value, Meta, undefined))].

key_value(K, V) ->
    [enc_str(1, K), enc_str(2, V)].

-spec decode_message_metadata(binary()) -> {ok, map()} | {error, term()}.
decode_message_metadata(Bin) ->
    case decode_fields(Bin) of
        {error, _} = Error -> Error;
        {ok, F} ->
            case validate_fields(F, message_metadata_schema()) of
                {error, _} = Error -> Error;
                ok ->
                    case key_value_list(4, F) of
                        {error, _} = Error -> Error;
                        {ok, Properties} ->
                            {ok, #{producer_name => get_str(1, F, <<>>),
                                   sequence_id => get_int(2, F, 0),
                                   publish_time => get_int(3, F, 0),
                                   properties => Properties,
                                   partition_key => opt_str(6, F),
                                   compression => get_int(8, F, 0),
                                   uncompressed_size => get_int(9, F, 0),
                                   num_messages_in_batch => opt_int(11, F),
                                   event_time => get_int(12, F, 0),
                                   partition_key_b64_encoded => get_int(17, F, 0) =/= 0,
                                   ordering_key => opt_bin(18, F),
                                   null_value => get_int(25, F, 0) =/= 0}}
                    end
            end
    end.

key_value_decode(Bin) ->
    case decode_fields(Bin) of
        {ok, F} ->
            case validate_fields(F, key_value_schema()) of
                ok -> {ok, {get_str(1, F, <<>>), get_str(2, F, <<>>)}};
                {error, _} = Error -> Error
            end;
        {error, _} = Error -> Error
    end.

key_value_list(Field, F) ->
    key_value_list_items(repeated(Field, F), []).

key_value_list_items([], Acc) ->
    {ok, lists:reverse(Acc)};
key_value_list_items([Bin | Rest], Acc) ->
    case key_value_decode(Bin) of
        {ok, Pair} -> key_value_list_items(Rest, [Pair | Acc]);
        {error, _} = Error -> Error
    end.

-spec decode_single_metadata(binary()) -> {ok, map()} | {error, term()}.
decode_single_metadata(Bin) ->
    case decode_fields(Bin) of
        {error, _} = Error -> Error;
        {ok, F} ->
            case validate_fields(F, single_metadata_schema()) of
                {error, _} = Error -> Error;
                ok ->
                    case key_value_list(1, F) of
                        {error, _} = Error -> Error;
                        {ok, Properties} ->
                            Meta = #{properties => Properties},
                            Meta1 = put_present(partition_key, opt_str(2, F), Meta),
                            Meta2 = put_present(payload_size, opt_int(3, F), Meta1),
                            Meta3 = put_present(event_time, opt_int(5, F), Meta2),
                            Meta4 = put_present(partition_key_b64_encoded,
                                                opt_bool(6, F), Meta3),
                            Meta5 = put_present(ordering_key, opt_bin(7, F), Meta4),
                            Meta6 = put_present(sequence_id, opt_int(8, F), Meta5),
                            {ok, put_present(null_value, opt_bool(9, F), Meta6)}
                    end
            end
    end.

put_present(_Key, undefined, Map) -> Map;
put_present(Key, Value, Map) -> Map#{Key => Value}.

%%%_* Protobuf primitives --------------------------------------------------

base(Type, Fields) ->
    iolist_to_binary([enc_varint(1, Type), Fields]).

key(Field, Wire) ->
    uvarint((Field bsl 3) bor Wire).

enc_varint(Field, V) ->
    [key(Field, 0), uvarint(V band 16#FFFFFFFFFFFFFFFF)].

enc_bool(_Field, false) -> [];
enc_bool(Field, true) -> enc_varint(Field, 1);
enc_bool(_Field, undefined) -> [].

enc_str(Field, Bin) ->
    [key(Field, 2), uvarint(byte_size(Bin)), Bin].

enc_opt_str(_Field, undefined) -> [];
enc_opt_str(Field, Bin) -> enc_str(Field, Bin).

enc_opt_bin(_Field, undefined) -> [];
enc_opt_bin(Field, Bin) -> enc_str(Field, Bin).

enc_opt_int(_Field, undefined) -> [];
enc_opt_int(Field, V) -> enc_varint(Field, V).

enc_opt_bool(_Field, undefined) -> [];
enc_opt_bool(Field, V) -> enc_bool(Field, V).

enc_msg(Field, Encoded) ->
    Bin = iolist_to_binary(Encoded),
    [key(Field, 2), uvarint(byte_size(Bin)), Bin].

uvarint(V) when V < 128 -> [V];
uvarint(V) -> [(V band 127) bor 128 | uvarint(V bsr 7)].

-spec decode_fields(binary()) -> {ok, map()} | {error, term()}.
decode_fields(Bin) when is_binary(Bin) ->
    df(Bin, #{}).

df(<<>>, Acc) ->
    {ok, Acc};
df(Bin, Acc) ->
    case get_uvarint(Bin) of
        {error, _} = Error -> Error;
        {ok, Key, R1} ->
            Field = Key bsr 3,
            Wire = Key band 7,
            case {Field, Wire} of
                {0, _} -> {error, invalid_field_number};
                {_, 3} -> {error, unsupported_wire_type};
                {_, 4} -> {error, unsupported_wire_type};
                _ -> df_field(Field, Wire, R1, Acc)
            end
    end.

df_field(Field, 0, R1, Acc) ->
    case get_uvarint(R1) of
        {ok, V, R2} -> df(R2, add(Field, 0, V, Acc));
        {error, _} = Error -> Error
    end;
df_field(Field, 1, R1, Acc) ->
    fixed_value(Field, 64, 1, R1, Acc);
df_field(Field, 2, R1, Acc) ->
    case get_uvarint(R1) of
        {ok, Len, R2} when Len =< ?MAX_FRAME_SIZE ->
            case byte_size(R2) >= Len of
                true ->
                    <<V:Len/binary, R3/binary>> = R2,
                    df(R3, add(Field, 2, V, Acc));
                false ->
                    {error, truncated_length_delimited}
            end;
        {ok, Len, _R2} ->
            {error, {invalid_length, Len}};
        {error, _} = Error ->
            Error
    end;
df_field(Field, 5, R1, Acc) ->
    fixed_value(Field, 32, 5, R1, Acc);
df_field(_Field, _Wire, _R1, _Acc) ->
    {error, unsupported_wire_type}.

fixed_value(Field, Bits, Wire, R1, Acc) ->
    case R1 of
        <<V:Bits/little-unsigned, R2/binary>> ->
            df(R2, add(Field, Wire, V, Acc));
        _ ->
            {error, {truncated_fixed, Bits}}
    end.

add(Field, Wire, Value, Acc) ->
    Acc#{Field => [Value | maps:get(Field, Acc, [])],
         {wire, Field} => [Wire | maps:get({wire, Field}, Acc, [])]}.

validate_fields(Fields, {Ints, Bins}) ->
    validate_wire(Ints, 0, Fields, validate_wire(Bins, 2, Fields, ok)).

validate_wire([], _Expected, _Fields, Error) -> Error;
validate_wire([Field | Rest], Expected, Fields, Error) ->
    case Error of
        {error, _} -> Error;
        ok ->
            case maps:find({wire, Field}, Fields) of
                error -> validate_wire(Rest, Expected, Fields, ok);
                {ok, Wires} ->
                    case lists:all(fun(Wire) -> Wire =:= Expected end, Wires) of
                        true -> validate_wire(Rest, Expected, Fields, ok);
                        false -> {error, {invalid_wire_type, Field}}
                    end
            end
    end.

repeated(Field, Fields) ->
    lists:reverse(maps:get(Field, Fields, [])).

get_int(Field, Fields, Default) ->
    case maps:get(Field, Fields, []) of
        [V | _] -> V;
        [] -> Default
    end.

get_bin(Field, Fields, Default) ->
    case maps:get(Field, Fields, []) of
        [V | _] when is_binary(V) -> V;
        _ -> Default
    end.

get_str(Field, Fields, Default) ->
    get_bin(Field, Fields, Default).

opt_int(Field, Fields) ->
    case maps:get(Field, Fields, []) of
        [V | _] -> V;
        [] -> undefined
    end.

opt_bin(Field, Fields) ->
    case maps:get(Field, Fields, []) of
        [V | _] -> V;
        [] -> undefined
    end.

opt_bool(Field, Fields) ->
    case opt_int(Field, Fields) of
        undefined -> undefined;
        Value -> Value =/= 0
    end.

opt_str(Field, Fields) ->
    opt_bin(Field, Fields).

-spec get_uvarint(binary()) ->
    {ok, non_neg_integer(), binary()} | {error, term()}.
get_uvarint(Bin) ->
    get_uvarint(Bin, 0, 0).

get_uvarint(<<>>, _Shift, _Acc) ->
    {error, truncated_varint};
get_uvarint(_Bin, 10, _Acc) ->
    {error, varint_too_long};
get_uvarint(<<B, _Rest/binary>>, 9, _Acc) when B > 1 ->
    {error, uint64_overflow};
get_uvarint(<<B, Rest/binary>>, Shift, Acc) ->
    Acc1 = Acc bor ((B band 127) bsl Shift),
    case B band 128 of
        0 -> {ok, Acc1, Rest};
        _ -> get_uvarint(Rest, Shift + 7, Acc1)
    end.

%%%_* CRC32C (Castagnoli) --------------------------------------------------

%% @doc CRC32C of a binary, the checksum Pulsar puts in front of every payload.
-spec crc32c(binary()) -> non_neg_integer().
crc32c(Bin) ->
    crc(Bin, 16#FFFFFFFF, table()) bxor 16#FFFFFFFF.

crc(<<>>, Crc, _Table) ->
    Crc;
crc(<<B, Rest/binary>>, Crc, Table) ->
    Index = (Crc bxor B) band 16#FF,
    crc(Rest, (Crc bsr 8) bxor element(Index + 1, Table), Table).

table() ->
    case persistent_term:get({?MODULE, crc_table}, undefined) of
        undefined ->
            Table = list_to_tuple([entry(N) || N <- lists:seq(0, 255)]),
            persistent_term:put({?MODULE, crc_table}, Table),
            Table;
        Table ->
            Table
    end.

entry(N) ->
    entry(N, 8).

entry(C, 0) ->
    C;
entry(C, N) ->
    C1 = case C band 1 of
             1 -> (C bsr 1) bxor 16#82F63B78;
             0 -> C bsr 1
         end,
    entry(C1, N - 1).
