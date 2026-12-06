%% @doc `jt808_codec': escape/unescape, XOR checksum, body-attr parsing,
%% 2013/2019 header layout, split package item, and encode/decode round-trips.
%%
%% Vectors were produced by a generator that mirrors the reference
%% spring-boot-starter-jt808 `trans'/`addVerify'/`verify'/`retrans' exactly, and
%% each was cross-checked: unescape + XOR reproduces the recorded checksum.
-module(jt808_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [xor_checksum_known,
          parse_attr_fields,
          escape_unescape_roundtrip,
          decodes_2013_location,
          decodes_2013_reply,
          decodes_2013_split_piece,
          decodes_2019_location,
          rejects_bad_checksum,
          reports_more_without_closing_delimiter,
          rejects_bad_header,
          encode_matches_2013_vector,
          encode_roundtrips_with_escaping].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

%% MsgID 0200, attr 000E (len 14), phone 013912345678, seq 0001, body 14 zeros,
%% CS 3D.
-define(LOC2013, <<16#7E,16#02,16#00,16#00,16#0E,16#01,16#39,16#12,16#34,16#56,16#78,
                   16#00,16#01,
                   0,0,0,0,0,0,0,0,0,0,0,0,0,0,
                   16#3D,16#7E>>).
%% MsgID 0001, attr 0004, phone 013912345678, seq 0002, body 00010001, CS 37.
-define(REPLY2013, <<16#7E,16#00,16#01,16#00,16#04,16#01,16#39,16#12,16#34,16#56,16#78,
                     16#00,16#02,16#00,16#01,16#00,16#01,16#37,16#7E>>).
%% Split piece A: attr 2007 (len 7), pkg 0002 0001, body 7 zeros, CS 17.
-define(SPLIT_A, <<16#7E,16#02,16#00,16#20,16#07,16#01,16#39,16#12,16#34,16#56,16#78,
                   16#00,16#01,16#00,16#02,16#00,16#01,
                   0,0,0,0,0,0,0, 16#17,16#7E>>).
%% Split piece B: pkg 0002 0002, CS 14.
-define(SPLIT_B, <<16#7E,16#02,16#00,16#20,16#07,16#01,16#39,16#12,16#34,16#56,16#78,
                   16#00,16#01,16#00,16#02,16#00,16#02,
                   0,0,0,0,0,0,0, 16#14,16#7E>>).
%% 2019: attr 400E (version + len 14), version 01, phone 10B, seq 0001, CS CC.
-define(LOC2019, <<16#7E,16#02,16#00,16#40,16#0E, 16#01,
                   16#08,16#60,16#12,16#34,16#56,16#78,16#90,16#12,16#34,16#56,
                   16#00,16#01,
                   0,0,0,0,0,0,0,0,0,0,0,0,0,0,
                   16#CC,16#7E>>).

xor_checksum_known(_) ->
    ?assertEqual(0, jt808_codec:xor_checksum(<<>>)),
    ?assertEqual(16#01 bxor 16#02 bxor 16#03, jt808_codec:xor_checksum(<<1,2,3>>)),
    ?assertEqual(0, jt808_codec:xor_checksum(<<16#FF, 16#FF>>)).

parse_attr_fields(_) ->
    ?assertEqual(#{body_len => 14, rsa => false, split => false, is_2019 => false},
                 jt808_codec:parse_attr(<<16#00, 16#0E>>)),
    ?assertEqual(#{body_len => 7, rsa => false, split => true, is_2019 => false},
                 jt808_codec:parse_attr(<<16#20, 16#07>>)),
    ?assertEqual(#{body_len => 14, rsa => false, split => false, is_2019 => true},
                 jt808_codec:parse_attr(<<16#40, 16#0E>>)),
    ?assertEqual(#{body_len => 0, rsa => true, split => false, is_2019 => false},
                 jt808_codec:parse_attr(<<16#04, 16#00>>)).

escape_unescape_roundtrip(_) ->
    Raw = <<16#7D, 16#00, 16#7E, 16#41, 16#7D, 16#7E>>,
    Esc = jt808_codec:escape(Raw),
    ?assertEqual(<<16#7D,16#01,16#00,16#7D,16#02,16#41,16#7D,16#01,16#7D,16#02>>, Esc),
    ?assertEqual(Raw, jt808_codec:unescape(Esc)).

decodes_2013_location(_) ->
    {ok, P, <<>>} = jt808_codec:decode(?LOC2013),
    ?assertEqual(16#0200, maps:get(msg_id, P)),
    ?assertEqual(<<16#01,16#39,16#12,16#34,16#56,16#78>>, maps:get(phone, P)),
    ?assertEqual(1, maps:get(seq, P)),
    ?assertEqual(false, maps:get(has_pkg, P)),
    ?assertEqual(false, maps:get(version2019, P)),
    ?assertEqual(14, maps:get(body_len, P)),
    ?assertEqual(binary:copy(<<0>>, 14), maps:get(body, P)),
    ?assertEqual(16#3D, maps:get(checksum, P)),
    ?assertEqual(<<16#00,16#0E>>, maps:get(body_attr, P)).

decodes_2013_reply(_) ->
    {ok, P, <<>>} = jt808_codec:decode(?REPLY2013),
    ?assertEqual(16#0001, maps:get(msg_id, P)),
    ?assertEqual(2, maps:get(seq, P)),
    ?assertEqual(4, maps:get(body_len, P)),
    ?assertEqual(<<16#00,16#01,16#00,16#01>>, maps:get(body, P)),
    ?assertEqual(16#37, maps:get(checksum, P)).

decodes_2013_split_piece(_) ->
    {ok, A, <<>>} = jt808_codec:decode(?SPLIT_A),
    ?assertEqual(true, maps:get(has_pkg, A)),
    ?assertEqual(2, maps:get(pkg_total, A)),
    ?assertEqual(1, maps:get(pkg_seq, A)),
    ?assertEqual(binary:copy(<<0>>, 7), maps:get(body, A)),
    {ok, B, <<>>} = jt808_codec:decode(?SPLIT_B),
    ?assertEqual(2, maps:get(pkg_seq, B)),
    ?assertEqual(7, maps:get(body_len, B)).

decodes_2019_location(_) ->
    {ok, P, <<>>} = jt808_codec:decode(?LOC2019),
    ?assertEqual(16#0200, maps:get(msg_id, P)),
    ?assertEqual(true, maps:get(version2019, P)),
    ?assertEqual(16#01, maps:get(version, P)),
    ?assertEqual(<<16#08,16#60,16#12,16#34,16#56,16#78,16#90,16#12,16#34,16#56>>,
                 maps:get(phone, P)),
    ?assertEqual(16#CC, maps:get(checksum, P)).

rejects_bad_checksum(_) ->
    N = byte_size(?LOC2013),
    <<Head:(N-2)/binary, _Cs, 16#7E>> = ?LOC2013,
    ?assertEqual({error, bad_checksum},
                 jt808_codec:decode(<<Head/binary, 16#00, 16#7E>>)).

reports_more_without_closing_delimiter(_) ->
    Part = binary:part(?LOC2013, 0, 10),
    ?assertEqual(more, jt808_codec:decode(Part)).

rejects_bad_header(_) ->
    ?assertEqual({error, bad_header}, jt808_codec:decode(<<"xx", 0, 0>>)).

encode_matches_2013_vector(_) ->
    Map = #{msg_id => 16#0200,
            phone => <<16#01,16#39,16#12,16#34,16#56,16#78>>,
            seq => 1,
            version2019 => false,
            has_pkg => false,
            body => binary:copy(<<0>>, 14)},
    ?assertEqual(?LOC2013, jt808_codec:encode(Map)).

encode_roundtrips_with_escaping(_) ->
    Body = <<16#7E, 16#7D, 16#00, 16#7E, 16#7D>>,
    Wire = jt808_codec:encode(#{msg_id => 16#0900,
                                phone => <<16#01,16#39,16#12,16#34,16#56,16#78>>,
                                seq => 9,
                                version2019 => false,
                                has_pkg => false,
                                body => Body}),
    %% The wire carries no bare 7E except the two delimiters.
    Inner = binary:part(Wire, 1, byte_size(Wire) - 2),
    ?assertEqual(nomatch, binary:match(Inner, <<16#7E>>)),
    {ok, P, <<>>} = jt808_codec:decode(Wire),
    ?assertEqual(Body, maps:get(body, P)),
    ?assertEqual(16#0900, maps:get(msg_id, P)).