%% @doc `jt905_codec': escape/unescape, XOR checksum, 7E-delimited header and
%% encode/decode round-trips. The known vector is the reference C# JT905 test's
%% 0x0200 location report, decoded field-for-field and re-encoded byte-for-byte.
-module(jt905_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [xor_checksum_known,
          escape_unescape_roundtrip,
          decodes_location_vector,
          encode_matches_location_vector,
          encode_roundtrips_with_escaping,
          rejects_bad_checksum,
          reports_more_without_closing_delimiter,
          rejects_bad_header,
          msg_id_names].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

location() ->
    binary:decode_hex(<<"7E020000271122334455660001"
                        "000000010000000200BA7F0E07E4F11C003C00"
                        "2110152110100104000004B00202006F0302006F"
                        "1C7E">>).

xor_checksum_known(_) ->
    ?assertEqual(0, jt905_codec:xor_checksum(<<>>)),
    ?assertEqual(16#01 bxor 16#02 bxor 16#03,
                 jt905_codec:xor_checksum(<<1,2,3>>)).

escape_unescape_roundtrip(_) ->
    Raw = <<16#7D, 16#00, 16#7E, 16#41, 16#7D, 16#7E>>,
    Esc = jt905_codec:escape(Raw),
    ?assertEqual(<<16#7D,16#01,16#00,16#7D,16#02,16#41,16#7D,16#01,16#7D,16#02>>,
                 Esc),
    ?assertEqual(Raw, jt905_codec:unescape(Esc)).

decodes_location_vector(_) ->
    {ok, P, <<>>} = jt905_codec:decode(location()),
    ?assertEqual(16#0200, maps:get(msg_id, P)),
    ?assertEqual(<<16#11,16#22,16#33,16#44,16#55,16#66>>, maps:get(isu, P)),
    ?assertEqual(1, maps:get(msg_num, P)),
    ?assertEqual(39, maps:get(body_len, P)),
    ?assertEqual(16#1C, maps:get(checksum, P)),
    ?assertEqual(39, byte_size(maps:get(body, P))).

encode_matches_location_vector(_) ->
    {ok, P, <<>>} = jt905_codec:decode(location()),
    ?assertEqual(location(),
                 jt905_codec:encode(#{msg_id => maps:get(msg_id, P),
                                      isu => maps:get(isu, P),
                                      msg_num => maps:get(msg_num, P),
                                      body => maps:get(body, P)})).

encode_roundtrips_with_escaping(_) ->
    Body = <<16#7E, 16#7D, 16#00, 16#7E, 16#7D>>,
    Wire = jt905_codec:encode(#{msg_id => 16#0700,
                                isu => <<16#11,16#22,16#33,16#44,16#55,16#66>>,
                                msg_num => 9,
                                body => Body}),
    Inner = binary:part(Wire, 1, byte_size(Wire) - 2),
    ?assertEqual(nomatch, binary:match(Inner, <<16#7E>>)),
    {ok, P, <<>>} = jt905_codec:decode(Wire),
    ?assertEqual(Body, maps:get(body, P)),
    ?assertEqual(16#0700, maps:get(msg_id, P)).

rejects_bad_checksum(_) ->
    N = byte_size(location()),
    Corrupt = binary:part(location(), 0, N - 3),
    ?assertEqual({error, bad_checksum},
                 jt905_codec:decode(<<Corrupt/binary, 16#00,16#00,16#7E>>)).

reports_more_without_closing_delimiter(_) ->
    ?assertEqual(more, jt905_codec:decode(binary:part(location(), 0, 10))).

rejects_bad_header(_) ->
    ?assertEqual({error, bad_header}, jt905_codec:decode(<<"xx", 0, 0>>)).

msg_id_names(_) ->
    ?assertEqual(<<"location_report">>, jt905_codec:msg_id_name(16#0200)),
    ?assertEqual(<<"terminal_register">>, jt905_codec:msg_id_name(16#0100)),
    ?assertEqual(undefined, jt905_codec:msg_id_name(16#FFFF)).
