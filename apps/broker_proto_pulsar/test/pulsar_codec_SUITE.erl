%% @doc S5 Pulsar wire codec: protobuf primitives, commands, message metadata,
%% the checksummed payload section and CRC32C. Pure functions, no sockets; the
%% connection behaviour lives in `pulsar_conn_SUITE' and the third-party-client
%% evidence in `test/protocol-compatibility/pulsar/'.
-module(pulsar_codec_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [crc32c_known_vector,
     frame_has_command_size_prefix,
     connect_decodes,
     producer_decodes,
     subscribe_decodes,
     subscribe_java_client_fields_decode,
     send_decodes,
     ack_decodes,
     ack_response_decodes,
     negative_ack_decodes,
     seek_decodes,
     payload_roundtrip,
     empty_payload_roundtrip,
     payload_checksum_detects_corruption,
     payload_without_magic,
     batch_payload_roundtrip,
     batch_message_with_empty_payload,
     message_metadata_roundtrip,
     simple_metadata_roundtrip,
     connected_frame,
     frame_command_size_boundaries,
     complete_frame_rejects_truncation,
     protobuf_varint_boundaries,
     protobuf_fixed_and_length_boundaries,
     protobuf_wire_type_boundaries,
     command_nested_errors,
     payload_metadata_size_boundaries,
     metadata_nested_errors,
     known_wire_types_are_checked,
     single_metadata_omits_absent_fields,
     single_metadata_preserves_ordering_key,
     single_metadata_preserves_base64_partition_key_flag,
     last_message_id_response_wire_fields,
     message_id_wire_structure,
     empty_payload_section_is_rejected,
     lookup_response_is_direct,
     non_payload_command_rejects_trailing_bytes].

suite() -> [{timetrap, {seconds, 20}}].

%%%_* Cases -----------------------------------------------------------------

crc32c_known_vector(_Config) ->
    %% RFC 3720 / Castagnoli test vector.
    ?assertEqual(16#E3069283, pulsar_codec:crc32c(<<"123456789">>)),
    ?assertEqual(0, pulsar_codec:crc32c(<<>>)),
    ok.

frame_has_command_size_prefix(_Config) ->
    Frame = iolist_to_binary(pulsar_codec:encode_connected(<<"v">>, 15)),
    <<CmdSize:32/signed, Rest/binary>> = Frame,
    ?assertEqual(CmdSize, byte_size(Rest)),
    %% The command itself is `BaseCommand' field 1 = type (3 = CONNECTED).
    {ok, #{type := connected}, <<>>} = pulsar_codec:decode_frame(Frame),
    ok.

connect_decodes(_Config) ->
    Cmd = command(2, 2, [str(1, <<"Pulsar-CPP">>), varint(4, 15)]),
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Cmd),
    ?assertEqual(connect, maps:get(type, Decoded)),
    ?assertEqual(<<"Pulsar-CPP">>, maps:get(client_version, Decoded)),
    ?assertEqual(15, maps:get(protocol_version, Decoded)),
    ok.

producer_decodes(_Config) ->
    Cmd = command(5, 5, [str(1, <<"persistent://t0/ns/t">>),
                         varint(2, 7),
                         varint(3, 42),
                         str(4, <<"prod-a">>)]),
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Cmd),
    ?assertEqual(producer, maps:get(type, Decoded)),
    ?assertEqual(<<"persistent://t0/ns/t">>, maps:get(topic, Decoded)),
    ?assertEqual(7, maps:get(producer_id, Decoded)),
    ?assertEqual(42, maps:get(request_id, Decoded)),
    ?assertEqual(<<"prod-a">>, maps:get(producer_name, Decoded)),
    ok.

subscribe_decodes(_Config) ->
    Cmd = command(4, 4, [str(1, <<"t">>),
                         str(2, <<"sub-a">>),
                         varint(3, 1),          % Shared
                         varint(4, 9),          % consumer id
                         varint(5, 11),         % request id
                         varint(8, 0),          % not durable
                         varint(13, 1)]),       % Earliest
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Cmd),
    ?assertEqual(subscribe, maps:get(type, Decoded)),
    ?assertEqual(shared, maps:get(sub_type, Decoded)),
    ?assertEqual(9, maps:get(consumer_id, Decoded)),
    ?assertEqual(false, maps:get(durable, Decoded)),
    ?assertEqual(earliest, maps:get(initial_position, Decoded)),
    ok.

subscribe_java_client_fields_decode(_Config) ->
    Cmd = command(4, 4, [str(1, <<"compat-pubsub">>),
                         str(2, <<"compat-sub">>),
                         varint(3, 0),
                         varint(4, 0),
                         varint(5, 2985185701974182917),
                         str(6, <<"f8e23">>),
                         varint(8, 1),
                         varint(11, 0),
                         varint(13, 1),
                         varint(15, 1),
                         varint(19, 0)]),
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Cmd),
    ?assertEqual(subscribe, maps:get(type, Decoded)),
    ?assertEqual(exclusive, maps:get(sub_type, Decoded)),
    ?assertEqual(earliest, maps:get(initial_position, Decoded)),
    ok.

send_decodes(_Config) ->
    Cmd = command(6, 6, [varint(1, 7), varint(2, 3),
                         varint(3, 1), varint(4, 99), varint(6, 9)]),
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Cmd),
    ?assertEqual(send, maps:get(type, Decoded)),
    ?assertEqual(7, maps:get(producer_id, Decoded)),
    ?assertEqual(3, maps:get(sequence_id, Decoded)),
    ?assertEqual(1, maps:get(num_messages, Decoded)),
    ?assertEqual(9, maps:get(highest_sequence_id, Decoded)),
    ok.

ack_decodes(_Config) ->
    Id = enc_fields([varint(1, 1), varint(2, 5), varint(3, -1)]),
    Cmd = command(10, 10, [varint(1, 9),
                           varint(2, 1),        % Cumulative
                           msg(3, Id),
                           varint(8, 21)]),
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Cmd),
    ?assertEqual(ack, maps:get(type, Decoded)),
    ?assertEqual(cumulative, maps:get(ack_type, Decoded)),
    ?assertEqual([{1, 5}], maps:get(message_ids, Decoded)),
    ?assertEqual(21, maps:get(request_id, Decoded)),
    ok.

ack_response_decodes(_Config) ->
    Frame = iolist_to_binary(pulsar_codec:encode_ack_response_error(
                              9, 21, 4, <<"ack rejected">>)),
    {ok, #{type := ack_response, consumer_id := 9, request_id := 21,
           error := 4, message := <<"ack rejected">>}, <<>>} =
        pulsar_codec:decode_frame(Frame),
    ok.

negative_ack_decodes(_Config) ->
    Id = enc_fields([varint(1, 1), varint(2, 5), varint(3, -1)]),
    Cmd = command(20, 20, [varint(1, 9), msg(2, Id)]),
    {ok, #{type := negative_ack, consumer_id := 9,
           message_ids := [{1, 5}]}, <<>>} = pulsar_codec:decode_frame(Cmd),
    ok.

seek_decodes(_Config) ->
    Meta = enc_fields([varint(1, 1), varint(2, 4), varint(3, -1)]),
    Cmd = command(28, 28, [varint(1, 9), varint(2, 22), msg(3, Meta)]),
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Cmd),
    ?assertEqual(seek, maps:get(type, Decoded)),
    ?assertEqual({1, 4}, maps:get(message_id, Decoded)),
    ok.

payload_roundtrip(_Config) ->
    Meta = #{producer_name => <<"p">>, sequence_id => 3,
             publish_time => 1700000000000, properties => [{<<"k">>, <<"v">>}],
             partition_key => <<"key">>, uncompressed_size => 5},
    Encoded = pulsar_codec:encode_message_metadata(Meta),
    Frame = iolist_to_binary(
              pulsar_codec:encode_payload_frame(
                command(6, 6, enc_fields([varint(1, 1), varint(2, 3)])),
                Encoded, <<"hello">>)),
    <<CmdSize:32/signed, Rest/binary>> = Frame,
    <<_Cmd:CmdSize/binary, Payload/binary>> = Rest,
    {ok, Meta2, <<"hello">>} = pulsar_codec:decode_payload(Payload),
    ?assertEqual(<<"p">>, maps:get(producer_name, Meta2)),
    ?assertEqual(3, maps:get(sequence_id, Meta2)),
    ?assertEqual(1700000000000, maps:get(publish_time, Meta2)),
    ?assertEqual([{<<"k">>, <<"v">>}], maps:get(properties, Meta2)),
    ?assertEqual(<<"key">>, maps:get(partition_key, Meta2)),
    ok.

%% A zero-byte message body is a legal payload: encode_payload_frame/3 wraps
%% the metadata + magic + crc32c with NO payload bytes, and decode_payload/1
%% must hand back an empty binary (not crash, not treat it as a missing
%% checksum). The payload cases above all carry a non-empty body (<<"hello">>,
%% <<"data">>, <<"raw">>); the empty-body path was only exercised at the
%% command-frame level, never through the checksummed payload section.
empty_payload_roundtrip(_Config) ->
    Meta = pulsar_codec:encode_message_metadata(#{sequence_id => 7}),
    Frame = iolist_to_binary(
              pulsar_codec:encode_payload_frame(
                command(6, 6, enc_fields([varint(1, 1), varint(2, 7)])),
                Meta, <<>>)),
    <<CmdSize:32/signed, Rest/binary>> = Frame,
    <<_Cmd:CmdSize/binary, Payload/binary>> = Rest,
    {ok, Meta2, Body} = pulsar_codec:decode_payload(Payload),
    ?assertEqual(7, maps:get(sequence_id, Meta2)),
    ?assertEqual(<<>>, Body),
    ok.

payload_checksum_detects_corruption(_Config) ->
    Meta = pulsar_codec:encode_message_metadata(#{publish_time => 1}),
    Frame = iolist_to_binary(
              pulsar_codec:encode_payload_frame(
                command(6, 6, enc_fields([varint(1, 1)])), Meta, <<"data">>)),
    <<CmdSize:32/signed, Rest/binary>> = Frame,
    <<_Cmd:CmdSize/binary, Payload/binary>> = Rest,
    {ok, _, <<"data">>} = pulsar_codec:decode_payload(Payload),
    %% Flip the last byte of the payload section and expect a checksum error.
    Size = byte_size(Payload),
    <<Head:(Size - 1)/binary, Last>> = Payload,
    Corrupt = <<Head/binary, (Last bxor 16#FF)>>,
    ?assertEqual({error, checksum_mismatch}, pulsar_codec:decode_payload(Corrupt)),
    ok.

payload_without_magic(_Config) ->
    Meta = pulsar_codec:encode_message_metadata(#{sequence_id => 9}),
    MetaBin = iolist_to_binary(Meta),
    Legacy = <<(byte_size(MetaBin)):32/signed, MetaBin/binary, "raw">>,
    {ok, Decoded, <<"raw">>} = pulsar_codec:decode_payload(Legacy),
    ?assertEqual(9, maps:get(sequence_id, Decoded)),
    ok.

batch_payload_roundtrip(_Config) ->
    %% A batch carries [meta_size][SingleMessageMetadata][payload] per message
    %% after the outer MessageMetadata.
    One = single(<<"a">>, 1, 3),
    Two = single(<<"bb">>, 2, 5),
    Meta = pulsar_codec:encode_message_metadata(
             #{num_messages_in_batch => 2, uncompressed_size => 3}),
    Frame = iolist_to_binary(
              pulsar_codec:encode_payload_frame(
                command(6, 6, [varint(1, 1), varint(3, 2)]),
                Meta, <<One/binary, Two/binary>>)),
    <<CmdSize:32/signed, Rest/binary>> = Frame,
    <<_Cmd:CmdSize/binary, Payload/binary>> = Rest,
    {ok, Outer, Batch} = pulsar_codec:decode_payload(Payload),
    ?assertEqual(2, maps:get(num_messages_in_batch, Outer)),
    <<S1:32/signed, R1/binary>> = Batch,
    <<M1:S1/binary, P1/binary>> = R1,
    {ok, Single1} = pulsar_codec:decode_single_metadata(M1),
    PSize1 = maps:get(payload_size, Single1),
    <<Payload1:PSize1/binary, R2/binary>> = P1,
    <<S2:32/signed, R3/binary>> = R2,
    <<M2:S2/binary, Payload2/binary>> = R3,
    {ok, Single2} = pulsar_codec:decode_single_metadata(M2),
    ?assertEqual(<<"a">>, Payload1),
    ?assertEqual(<<"bb">>, Payload2),
    ?assertEqual(1, maps:get(payload_size, Single1)),
    ?assertEqual(2, maps:get(payload_size, Single2)),
    ok.

%% A batch message with a zero-byte body is legal: the single metadata's
%% payload_size is 0, so after the metadata there are no payload bytes. The
%% split <<Payload:PSize/binary, Rest/binary>> must yield an empty Payload
%% and leave the following message's [meta_size] header intact in Rest. The
%% batch case above only carries non-empty single payloads; an empty one
%% inside a batch was untested (it is the batch-level analogue of the
%% empty-payload-body case, but here the boundary is the per-message split,
%% not the outer payload section).
batch_message_with_empty_payload(_Config) ->
    One = single(<<>>, 1, 0),           %% zero-byte message body
    Two = single(<<"bb">>, 2, 2),
    Meta = pulsar_codec:encode_message_metadata(
             #{num_messages_in_batch => 2, uncompressed_size => 2}),
    Frame = iolist_to_binary(
              pulsar_codec:encode_payload_frame(
                command(6, 6, [varint(1, 1), varint(3, 2)]),
                Meta, <<One/binary, Two/binary>>)),
    <<CmdSize:32/signed, Rest/binary>> = Frame,
    <<_Cmd:CmdSize/binary, Payload/binary>> = Rest,
    {ok, Outer, Batch} = pulsar_codec:decode_payload(Payload),
    ?assertEqual(2, maps:get(num_messages_in_batch, Outer)),
    <<S1:32/signed, R1/binary>> = Batch,
    <<M1:S1/binary, P1/binary>> = R1,
    {ok, Single1} = pulsar_codec:decode_single_metadata(M1),
    ?assertEqual(0, maps:get(payload_size, Single1)),
    PSize1 = maps:get(payload_size, Single1),
    <<Payload1:PSize1/binary, R2/binary>> = P1,
    ?assertEqual(<<>>, Payload1),
    %% The empty first message must not eat into the second's header.
    <<S2:32/signed, R3/binary>> = R2,
    <<M2:S2/binary, Payload2/binary>> = R3,
    {ok, Single2} = pulsar_codec:decode_single_metadata(M2),
    ?assertEqual(2, maps:get(payload_size, Single2)),
    ?assertEqual(<<"bb">>, Payload2),
    ok.

message_metadata_roundtrip(_Config) ->
    Meta = #{producer_name => <<"prod">>, sequence_id => 7,
             publish_time => 1234567890,
             properties => [{<<"a">>, <<"1">>}, {<<"b">>, <<"2">>}],
             partition_key => <<"pk">>, uncompressed_size => 4,
             event_time => 99, num_messages_in_batch => 2,
             ordering_key => <<"ok">>, null_value => true},
    {ok, Decoded} = pulsar_codec:decode_message_metadata(
                       iolist_to_binary(pulsar_codec:encode_message_metadata(Meta))),
    ?assertEqual(<<"prod">>, maps:get(producer_name, Decoded)),
    ?assertEqual(7, maps:get(sequence_id, Decoded)),
    ?assertEqual(1234567890, maps:get(publish_time, Decoded)),
    ?assertEqual([{<<"a">>, <<"1">>}, {<<"b">>, <<"2">>}],
                 maps:get(properties, Decoded)),
    ?assertEqual(<<"pk">>, maps:get(partition_key, Decoded)),
    ?assertEqual(4, maps:get(uncompressed_size, Decoded)),
    ?assertEqual(99, maps:get(event_time, Decoded)),
    ?assertEqual(2, maps:get(num_messages_in_batch, Decoded)),
    ?assertEqual(<<"ok">>, maps:get(ordering_key, Decoded)),
    ?assertEqual(true, maps:get(null_value, Decoded)),
    ok.

simple_metadata_roundtrip(_Config) ->
    {ok, Single} = pulsar_codec:decode_single_metadata(single_meta(<<"x">>, 8)),
    ?assertEqual(1, maps:get(payload_size, Single)),
    ?assertEqual(8, maps:get(sequence_id, Single)),
    ok.

connected_frame(_Config) ->
    Frame = iolist_to_binary(pulsar_codec:encode_connected(<<"umq">>, 15)),
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Frame),
    ?assertEqual(connected, maps:get(type, Decoded)),
    ok.

frame_command_size_boundaries(_Config) ->
    %% Only the command itself is incomplete: a bounded frame remains pending.
    ?assertEqual(more, pulsar_codec:decode_frame(frame(<<16#08>>, 2))),
    ?assertEqual(more, pulsar_codec:decode_frame(<<>>)),
    ?assertEqual(more, pulsar_codec:decode_frame(<<1:32>>)),
    ?assertMatch({error, _}, pulsar_codec:decode_frame(<<1:32/unsigned, 1>>)),
    %% Zero, negative (the high bit set), and excessive sizes are invalid now,
    %% not pending or bad matches. Exactly 5 MiB remains an accepted bound.
    ?assertMatch({error, _}, pulsar_codec:decode_frame(<<0:32>>)),
    ?assertMatch({error, _}, pulsar_codec:decode_frame(<<16#FFFFFFFF:32>>)),
    ?assertMatch({error, _},
                 pulsar_codec:decode_frame(
                   <<(5 * 1024 * 1024 + 1):32/unsigned>>)),
    Max = 5 * 1024 * 1024,
    MaxCommand = iolist_to_binary([<<16#08, 99>>,
                                   msg(15, binary:copy(<<0>>, Max - 7))]),
    ?assertEqual(Max, byte_size(MaxCommand)),
    {ok, #{type := {unknown, 99}}, <<>>} =
        pulsar_codec:decode_frame(frame(MaxCommand, byte_size(MaxCommand))),
    ok.

complete_frame_rejects_truncation(_Config) ->
    ?assertEqual({error, truncated_frame}, pulsar_codec:decode_complete_frame(<<>>)),
    ?assertEqual({error, truncated_frame},
                 pulsar_codec:decode_complete_frame(frame(<<16#08>>, 2))),
    Valid = iolist_to_binary(pulsar_codec:encode_pong()),
    {ok, #{type := pong}, <<>>} = pulsar_codec:decode_complete_frame(Valid),
    ok.

protobuf_varint_boundaries(_Config) ->
    ValidMax = iolist_to_binary([255 || _ <- lists:seq(1, 9)] ++ [1]),
    {ok, #{type := {unknown, _}}, <<>>} =
        pulsar_codec:decode_frame(frame(<<16#08, ValidMax/binary>>,
                                        byte_size(ValidMax) + 1)),
    %% Truncated, overlong, and uint64-overflowing varints are controlled errors.
    TruncatedKey = <<16#80>>,
    TruncatedValue = <<16#08, 16#80>>,
    Overlong = <<16#08, (iolist_to_binary([16#80 || _ <- lists:seq(1, 10)]))/binary>>,
    Overflow = <<16#08, (iolist_to_binary([16#80 || _ <- lists:seq(1, 9)] ++
                                        [16#82]))/binary>>,
    lists:foreach(
      fun(Bin) ->
          ?assertMatch({error, _},
                       pulsar_codec:decode_frame(frame(Bin, byte_size(Bin))))
      end,
      [TruncatedKey, TruncatedValue, Overlong, Overflow]),
    ?assertMatch({error, _}, pulsar_codec:decode_frame(frame(<<16#00, 16#10, 1>>, 3))),
    ok.

protobuf_fixed_and_length_boundaries(_Config) ->
    lists:foreach(
      fun({Wire, Bytes}) ->
          Prefix = <<((2 bsl 3) bor Wire):8>>,
          Truncated = <<Prefix/binary, 0:(Bytes * 8 - 8)>>,
          Command = <<16#08, 99, Truncated/binary>>,
          ?assertMatch({error, _},
                       pulsar_codec:decode_frame(frame(Command, byte_size(Command)))),
          Full = <<Prefix/binary, 0:(Bytes * 8)>>,
          Command1 = <<16#08, 99, Full/binary>>,
          ?assertMatch({ok, #{type := {unknown, 99}}, <<>>},
                       pulsar_codec:decode_frame(frame(Command1, byte_size(Command1))))
      end,
      [{1, 8}, {5, 4}]),
    Truncated = <<16#0A, 2:8, 16#FF>>,
    HugeLength = <<16#0A, 16#FF, 16#FF, 16#FF, 16#FF, 16#FF,
                   16#FF, 16#FF, 16#FF, 16#FF, 16#01>>,
    OversizedLength = <<16#0A, (5 * 1024 * 1024 + 1):32/unsigned>>,
    ?assertMatch({error, _},
                 pulsar_codec:decode_frame(frame(Truncated, byte_size(Truncated)))),
    ?assertMatch({error, _},
                 pulsar_codec:decode_frame(frame(HugeLength, byte_size(HugeLength)))),
    ?assertMatch({error, _}, pulsar_codec:decode_frame(
                               frame(OversizedLength, byte_size(OversizedLength)))),
    ok.

protobuf_wire_type_boundaries(_Config) ->
    lists:foreach(
      fun(Wire) ->
          Bin = <<(8 + Wire)>>,
          ?assertMatch({error, _}, pulsar_codec:decode_frame(frame(Bin, byte_size(Bin))))
      end,
      [3, 4, 6, 7]),
    ok.

command_nested_errors(_Config) ->
    Malformed = <<16#80>>,
    BadKeyValue = <<16#0A, 2, 16#FF>>,
    MessageId = <<16#10, 16#80>>,
    MalformedConnect = command(2, 2, [Malformed]),
    BadAckId = command(10, 10, [msg(3, MessageId)]),
    BadNegativeAckId = command(20, 20, [msg(2, MessageId)]),
    BadMessageId = command(9, 9, [msg(2, MessageId)]),
    BadSeekId = command(28, 28, [msg(3, MessageId)]),
    lists:foreach(
      fun(Bin) ->
          ?assertMatch({error, _}, pulsar_codec:decode_frame(Bin))
      end,
      [MalformedConnect, BadAckId, BadNegativeAckId, BadMessageId, BadSeekId]),
    %% Unknown wire types nested in key/value properties also propagate.
    ?assertMatch({error, _},
                 pulsar_codec:decode_message_metadata(enc_fields([msg(4, BadKeyValue)]))),
    ok.

payload_metadata_size_boundaries(_Config) ->
    Meta = iolist_to_binary(pulsar_codec:encode_message_metadata(#{sequence_id => 1})),
    Checked = <<(byte_size(Meta)):32/unsigned, Meta/binary, "body">>,
    WithMagic = <<16#0E01:16/unsigned,
                  (pulsar_codec:crc32c(Checked)):32/unsigned, Checked/binary>>,
    {ok, _, <<"body">>} = pulsar_codec:decode_payload(WithMagic),
    lists:foreach(
      fun(Payload) ->
          ?assertMatch({error, _}, pulsar_codec:decode_payload(Payload))
      end,
      [<<16#0E01:16/unsigned, 0:32>>,
       <<16#0E01:16/unsigned, 0:32, 1:8>>,
       <<16#0E01:16/unsigned, 0:32, 1:8, 2:8>>,
       <<16#0E01:16/unsigned, 0:32, 1:8, 2:8, 3:8>>,
       <<16#FFFFFFFF:32>>,
       <<16#FFFFFFFF:32, Meta/binary>>,
       <<(5 * 1024 * 1024 + 1):32/unsigned>>,
       <<(byte_size(Meta) + 1):32/unsigned, Meta/binary>>]),
    %% A checksummed metadata field may not hide a truncated protobuf value.
    BadMeta = <<16#0A, 2:8, 16#FF>>,
    BadChecked = <<(byte_size(BadMeta)):32/unsigned, BadMeta/binary>>,
    BadMagic = <<16#0E01:16/unsigned,
                 (pulsar_codec:crc32c(BadChecked)):32/unsigned, BadChecked/binary>>,
    ?assertMatch({error, _}, pulsar_codec:decode_payload(BadMagic)),
    ?assertMatch({error, _}, pulsar_codec:decode_payload(BadChecked)),
    ok.

metadata_nested_errors(_Config) ->
    BadKeyValue = <<16#0A, 2:8, 16#FF>>,
    ?assertMatch({error, _},
                 pulsar_codec:decode_message_metadata(enc_fields([msg(4, BadKeyValue)]))),
    ?assertMatch({error, _},
                 pulsar_codec:decode_single_metadata(enc_fields([msg(1, BadKeyValue)]))),
    ok.

known_wire_types_are_checked(_Config) ->
    BadBase = frame(enc_fields([str(1, <<"send">>)]),
                    byte_size(enc_fields([str(1, <<"send">>)]))),
    BadProducer = command(5, 5, [str(2, <<"7">>)]),
    FixedProducer = command(5, 5, [key(2, 1), <<7:64/little-unsigned>>]),
    BadMessageId = command(28, 28, [msg(3, enc_fields([str(1, <<"1">>)]))]),
    lists:foreach(
      fun(Bin) ->
          ?assertMatch({error, {invalid_wire_type, _}}, pulsar_codec:decode_frame(Bin))
      end, [BadBase, BadProducer, FixedProducer, BadMessageId]),
    ?assertMatch({error, {invalid_wire_type, 2}},
                 pulsar_codec:decode_message_metadata(enc_fields([str(2, <<"7">>)]))),
    ?assertMatch({error, {invalid_wire_type, 3}},
                 pulsar_codec:decode_single_metadata(enc_fields([str(3, <<"1">>)]))),
    ?assertMatch({error, {invalid_wire_type, 1}},
                 pulsar_codec:decode_message_metadata(
                   enc_fields([msg(4, enc_fields([varint(1, 1)]))]))),
    ok.

single_metadata_omits_absent_fields(_Config) ->
    {ok, Single} = pulsar_codec:decode_single_metadata(<<>>),
    ?assertEqual(#{properties => []}, Single),
    ok.

single_metadata_preserves_ordering_key(_Config) ->
    {ok, Single} = pulsar_codec:decode_single_metadata(
                     enc_fields([str(7, <<"message-order">>)])),
    ?assertEqual(<<"message-order">>, maps:get(ordering_key, Single)),
    ok.

single_metadata_preserves_base64_partition_key_flag(_Config) ->
    {ok, Absent} = pulsar_codec:decode_single_metadata(<<>>),
    ?assertNot(maps:is_key(partition_key_b64_encoded, Absent)),
    {ok, ExplicitFalse} = pulsar_codec:decode_single_metadata(
                           enc_fields([varint(6, 0)])),
    {ok, ExplicitTrue} = pulsar_codec:decode_single_metadata(
                          enc_fields([varint(6, 1)])),
    ?assertEqual(false, maps:get(partition_key_b64_encoded, ExplicitFalse)),
    ?assertEqual(true, maps:get(partition_key_b64_encoded, ExplicitTrue)),
    ?assertMatch({error, {invalid_wire_type, 6}},
                 pulsar_codec:decode_single_metadata(enc_fields([str(6, <<"0">>)]))),
    ok.

last_message_id_response_wire_fields(_Config) ->
    Id = enc_fields([varint(1, 1), varint(2, 7), varint(3, -1)]),
    Cmd = command(30, 30, [msg(1, Id), varint(2, 44)]),
    {ok, Decoded, <<>>} = pulsar_codec:decode_frame(Cmd),
    ?assertEqual(#{type => last_message_id_response, request_id => 44,
                   message_id => 7}, Decoded),
    Frame = iolist_to_binary(pulsar_codec:encode_last_message_id_response(44, 7)),
    ?assertEqual(Decoded, element(2, pulsar_codec:decode_frame(Frame))),
    ok.

message_id_wire_structure(_Config) ->
    %% `pulsar_codec:message_id/1' builds the wire bytes for a MessageId:
    %% ledgerId=1 (single-ledger broker), the caller-supplied entryId, and
    %% partition=-1 (unpartitioned).  The broker stamps producer-name and
    %% sequence-id into this structure on every send-receipt, so a wrong field
    %% number or value would silently mislabel every message on the wire.
    %% The encoder uses varints with field tags; the decoder in
    %% `last_message_id_response_wire_fields' proves the wire layout is
    %% `[tag1][varint(1)][tag2][varint(EntryId)][tag3][varint(-1)]'.
    Expected = enc_fields([varint(1, 1), varint(2, 0), varint(3, -1)]),
    Actual = iolist_to_binary(pulsar_codec:message_id(0)),
    ?assertEqual(Expected, Actual),
    %% A non-zero entryId produces different bytes.
    Expected42 = enc_fields([varint(1, 1), varint(2, 42), varint(3, -1)]),
    Actual42 = iolist_to_binary(pulsar_codec:message_id(42)),
    ?assertEqual(Expected42, Actual42),
    ?assertNotEqual(Actual, Actual42),
    ok.

empty_payload_section_is_rejected(_Config) ->
    ?assertEqual({error, missing_payload}, pulsar_codec:decode_payload(<<>>)),
    ok.

lookup_response_is_direct(_Config) ->
    Frame = iolist_to_binary(pulsar_codec:encode_lookup_response(
                              6, <<"pulsar://broker:6650">>, true)),
    {ok, #{type := lookup_response, proxy_through_service_url := false}, <<>>} =
        pulsar_codec:decode_frame(Frame),
    ok.

non_payload_command_rejects_trailing_bytes(_Config) ->
    Cmd = command(2, 2, [str(1, <<"client">>), varint(4, 15)]),
    ?assertEqual({error, {unexpected_payload, connect}},
                 pulsar_codec:decode_frame(<<Cmd/binary, 0>>)),
    ok.

%%%_* Helpers ---------------------------------------------------------------

%% Frame body for decoder-only tests whose command need not be protobuf-valid.
frame(Cmd, CmdSize) ->
    <<CmdSize:32/unsigned, Cmd/binary>>.

%% Build a full command frame the way a client would: [command_size][cmd],
%% where the command is a BaseCommand: field 1 = type, FieldNo = the nested
%% command message.
command(Type, FieldNo, NestedFields) ->
    Base = iolist_to_binary([varint(1, Type), msg(FieldNo, NestedFields)]),
    <<(byte_size(Base)):32/signed, Base/binary>>.

enc_fields(Fields) ->
    iolist_to_binary(Fields).

varint(Field, V) ->
    [key(Field, 0), uvarint(V band 16#FFFFFFFFFFFFFFFF)].

str(Field, Bin) ->
    [key(Field, 2), uvarint(byte_size(Bin)), Bin].

msg(Field, Encoded) ->
    Bin = iolist_to_binary(Encoded),
    [key(Field, 2), uvarint(byte_size(Bin)), Bin].

key(Field, Wire) ->
    uvarint((Field bsl 3) bor Wire).

uvarint(V) when V < 128 -> [V];
uvarint(V) -> [(V band 127) bor 128 | uvarint(V bsr 7)].

single(Payload, SequenceId, _PayloadSize) ->
    Meta = single_meta(Payload, SequenceId),
    <<(byte_size(Meta)):32/signed, Meta/binary, Payload/binary>>.

single_meta(Payload, SequenceId) ->
    iolist_to_binary(
      [key(3, 0), uvarint(byte_size(Payload)),          % payload_size
       key(8, 0), uvarint(SequenceId)]).                 % sequence_id
