%% @doc `jt809_codec': escape/unescape, CRC-16/CCITT-FALSE, header layout,
%% 2019 time field and encode/decode round-trips.
%%
%% The 2011 login vector is the one committed by the reference C# JT809 test
%% (`JT809_0x1001PackageTest'): decoding it must reproduce every header field,
%% and re-encoding must reproduce the bytes exactly.
-module(jt809_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [crc16_known,
          escape_unescape_roundtrip,
          decodes_2011_login_vector,
          encode_matches_2011_login_vector,
          decodes_2019_time_header,
          rejects_bad_checksum,
          reports_more_without_end_delimiter,
          rejects_bad_header,
          body_meta_exchange_prefix].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

%% Exactly the reference C# JT809 test vector (72 bytes on the wire).
login2011() ->
    binary:decode_hex(<<"5B000000480000008510010133EFB8010000000000270F"
                        "0133EFB832303138303932303132372E302E302E31"
                        "00000000000000000000000000000000000000000000000329"
                        "6A915D">>).

crc16_known(_) ->
    Frame = login2011(),
    ?assertEqual(16#FFFF, jt809_codec:crc16(<<>>)),
    ?assertEqual(16#6A91,
                 jt809_codec:crc16(binary:part(Frame, 1, byte_size(Frame) - 4))).

escape_unescape_roundtrip(_) ->
    Raw = <<16#5B, 16#5A, 16#5D, 16#5E, 16#41>>,
    Esc = jt809_codec:escape(Raw),
    ?assertEqual(<<16#5A,16#01, 16#5A,16#02, 16#5E,16#01, 16#5E,16#02, 16#41>>,
                 Esc),
    ?assertEqual(Raw, jt809_codec:unescape(Esc)).

decodes_2011_login_vector(_) ->
    {ok, P, <<>>} = jt809_codec:decode(login2011()),
    ?assertEqual(16#1001, maps:get(business_type, P)),
    ?assertEqual(16#85, maps:get(msg_sn, P)),
    ?assertEqual(16#0133EFB8, maps:get(gnss_center_id, P)),
    ?assertEqual(<<1,0,0>>, maps:get(version, P)),
    ?assertEqual(0, maps:get(encrypt_flag, P)),
    ?assertEqual(16#270F, maps:get(encrypt_key, P)),
    ?assertEqual(46, maps:get(body_len, P)),
    ?assertEqual(false, maps:get(version2019, P)),
    ?assertEqual(undefined, maps:get(time, P)),
    ?assertEqual(16#6A91, maps:get(checksum, P)),
    ?assertEqual(72, maps:get(msg_length, P)).

encode_matches_2011_login_vector(_) ->
    {ok, P, <<>>} = jt809_codec:decode(login2011()),
    Encoded = jt809_codec:encode(#{msg_sn => maps:get(msg_sn, P),
                                   business_type => maps:get(business_type, P),
                                   gnss_center_id => maps:get(gnss_center_id, P),
                                   version => maps:get(version, P),
                                   encrypt_flag => maps:get(encrypt_flag, P),
                                   encrypt_key => maps:get(encrypt_key, P),
                                   body => maps:get(body, P)}),
    ?assertEqual(login2011(), Encoded).

decodes_2019_time_header(_) ->
    Time = <<16#20,16#24,16#01,16#01,16#12,16#00,16#00,16#00>>,
    Wire = jt809_codec:encode(#{version2019 => true,
                                msg_sn => 7,
                                business_type => 16#1005,
                                gnss_center_id => 16#01020304,
                                version => <<1,0,0>>,
                                time => Time,
                                body => <<>>}),
    ?assertEqual(34, byte_size(Wire)),
    {ok, P, <<>>} = jt809_codec:decode(Wire, true),
    ?assertEqual(true, maps:get(version2019, P)),
    ?assertEqual(Time, maps:get(time, P)),
    ?assertEqual(16#1005, maps:get(business_type, P)),
    ?assertEqual(0, maps:get(body_len, P)).
    %% The wire does not advertise the revision: a 2011 reader sees the
    %% 8-byte time as body, which is why `version2019' is explicit config.

rejects_bad_checksum(_) ->
    N = byte_size(login2011()),
    Corrupt = binary:part(login2011(), 0, N - 3),
    ?assertEqual({error, bad_checksum},
                 jt809_codec:decode(<<Corrupt/binary, 16#00,16#00,16#5D>>)).

reports_more_without_end_delimiter(_) ->
    ?assertEqual(more, jt809_codec:decode(binary:part(login2011(), 0, 20))).

rejects_bad_header(_) ->
    ?assertEqual({error, bad_header}, jt809_codec:decode(<<"xx", 0, 0>>)).

body_meta_exchange_prefix(_) ->
    VehicleNo = <<"A12345", 0,0,0,0,0,0,0,0,0,0,0,0,0,0,0>>,
    Body = <<VehicleNo/binary, 2:8, 16#1202:16, 0:32>>,
    Meta = jt809_codec:body_meta(16#1200, Body),
    ?assertEqual(VehicleNo, maps:get(vehicle_no, Meta)),
    ?assertEqual(2, maps:get(vehicle_color, Meta)),
    ?assertEqual(16#1202, maps:get(sub_business_type, Meta)),
    %% Link-management bodies are not exchange-prefixed.
    ?assertEqual(#{}, jt809_codec:body_meta(16#1001, Body)).
