%% @doc `jt32960_codec': BCC, header layout, data-unit length and encode/decode
%% round-trips. The vectors are the ones committed by the reference C#
%% `JTNE.Protocol.Test' device package tests: a zero-body heartbeat and a login
%% with a 42-byte data unit, each decoded field-for-field and re-encoded
%% byte-for-byte.
-module(jt32960_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [bcc_known,
          decodes_heartbeat_vector,
          encode_matches_heartbeat_vector,
          decodes_login_vector_with_body,
          encode_matches_login_vector,
          rejects_bad_checksum,
          reports_more_without_full_header,
          reports_more_when_body_incomplete,
          rejects_bad_header,
          rejects_unsupported_encryption,
          trim_vin_strips_padding,
          msg_id_names].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

heartbeat() ->
    binary:decode_hex(<<"232307FE3132333435363738390000000000000000010000C9">>).

login() ->
    binary:decode_hex(
      <<"232301FE313233343536373839000000000000000001002A"
        "130116173738000131323334353637383939383736353433323130300304"
        "313233343435363739383730FD">>).

bcc_known(_) ->
    ?assertEqual(0, jt32960_codec:bcc(<<>>)),
    ?assertEqual(16#C9, jt32960_codec:bcc(binary:part(heartbeat(), 2, 22))),
    ?assertEqual(16#FD, jt32960_codec:bcc(binary:part(login(), 2,
                                                      byte_size(login()) - 3))).

decodes_heartbeat_vector(_) ->
    {ok, P, <<>>} = jt32960_codec:decode(heartbeat()),
    ?assertEqual(16#07, maps:get(msg_id, P)),
    ?assertEqual(16#FE, maps:get(ask_id, P)),
    ?assertEqual(<<49,50,51,52,53,54,55,56,57,0,0,0,0,0,0,0,0>>,
                 maps:get(vin, P)),
    ?assertEqual(16#01, maps:get(encrypt_method, P)),
    ?assertEqual(0, maps:get(data_unit_length, P)),
    ?assertEqual(<<>>, maps:get(body, P)),
    ?assertEqual(16#C9, maps:get(checksum, P)),
    ?assertEqual(25, maps:get(wire_length, P)).

encode_matches_heartbeat_vector(_) ->
    {ok, P, <<>>} = jt32960_codec:decode(heartbeat()),
    ?assertEqual(heartbeat(),
                 jt32960_codec:encode(#{msg_id => maps:get(msg_id, P),
                                        ask_id => maps:get(ask_id, P),
                                        vin => maps:get(vin, P),
                                        encrypt_method => maps:get(encrypt_method, P),
                                        body => maps:get(body, P)})).

decodes_login_vector_with_body(_) ->
    {ok, P, <<>>} = jt32960_codec:decode(login()),
    ?assertEqual(16#01, maps:get(msg_id, P)),
    ?assertEqual(16#FE, maps:get(ask_id, P)),
    ?assertEqual(42, maps:get(data_unit_length, P)),
    ?assertEqual(42, byte_size(maps:get(body, P))),
    ?assertEqual(16#FD, maps:get(checksum, P)),
    ?assertEqual(<<"123456789">>, jt32960_codec:trim_vin(maps:get(vin, P))).

encode_matches_login_vector(_) ->
    {ok, P, <<>>} = jt32960_codec:decode(login()),
    ?assertEqual(login(),
                 jt32960_codec:encode(#{msg_id => maps:get(msg_id, P),
                                        ask_id => maps:get(ask_id, P),
                                        vin => maps:get(vin, P),
                                        encrypt_method => maps:get(encrypt_method, P),
                                        body => maps:get(body, P)})).

rejects_bad_checksum(_) ->
    N = byte_size(login()),
    Corrupt = binary:part(login(), 0, N - 1),
    ?assertEqual({error, bad_checksum},
                 jt32960_codec:decode(<<Corrupt/binary, 16#00>>)).

reports_more_without_full_header(_) ->
    ?assertEqual(more, jt32960_codec:decode(binary:part(heartbeat(), 0, 10))).

reports_more_when_body_incomplete(_) ->
    ?assertEqual(more, jt32960_codec:decode(binary:part(login(), 0, 40))).

rejects_bad_header(_) ->
    ?assertEqual({error, bad_header}, jt32960_codec:decode(<<"xx", 0, 0>>)).

rejects_unsupported_encryption(_) ->
    %% A well-formed frame whose data unit is declared AES-encrypted: the front
    %% end cannot land it, so it must fail loudly rather than emit ciphertext.
    Frame = jt32960_codec:encode(#{msg_id => 16#02,
                                   vin => <<"123456789">>,
                                   encrypt_method => 16#03,
                                   body => <<1,2,3,4>>}),
    ?assertMatch({error, {unsupported_encryption, 16#03}},
                 jt32960_codec:decode(Frame)).

trim_vin_strips_padding(_) ->
    ?assertEqual(<<"123456789">>,
                 jt32960_codec:trim_vin(<<"123456789",0,0,0,0,0,0,0,0>>)),
    ?assertEqual(<<"ABCDEFGHIJKLMNOPQ">>,
                 jt32960_codec:trim_vin(<<"ABCDEFGHIJKLMNOPQ">>)).

msg_id_names(_) ->
    ?assertEqual(<<"vehicle_login">>, jt32960_codec:msg_id_name(16#01)),
    ?assertEqual(<<"heartbeat">>, jt32960_codec:msg_id_name(16#07)),
    ?assertEqual(<<"realtime_upload">>, jt32960_codec:msg_id_name(16#02)),
    ?assertEqual(undefined, jt32960_codec:msg_id_name(16#FF)).
