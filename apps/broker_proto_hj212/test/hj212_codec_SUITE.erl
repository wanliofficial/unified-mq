%% @doc `hj212_codec' wire rules: header/length, data segment, CRC16/IBM,
%% data-area splitting, round-trip encode and the CN=9014 answer.
-module(hj212_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [crc16_empty_is_ffff,
          crc16_known_vector,
          decodes_upload_frame,
          parses_data_area,
          parses_empty_cp,
          parses_multipart_fields,
          rejects_bad_crc,
          reports_more_when_truncated,
          rejects_bad_header,
          rejects_non_digit_length,
          encode_roundtrips,
          response_is_9014,
          no_response_without_a_bit,
          response_ignores_response_commands,
          response_requires_identity,
          roundtrips_utf8_value].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

-define(UPLOAD, <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                  "MN=010000A8900016F000169DC0;Flag=5;CP=&&DataTime=20240101123045;"
                  "a21001-Rtd=25.40,a21001-Flag=N&&E981\r\n">>).
-define(NOACK, <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=4;CP=&&DataTime=20240101123045;"
                 "a21001-Rtd=25.40,a21001-Flag=N&&EA41\r\n">>).
-define(MULTI, <<"##0154QN=20240101123045123;ST=32;CN=2051;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=6;PNUM=2;PNO=1;"
                 "CP=&&DataTime=20240101123000;a21001-Avg=25.40,a21001-Flag=N&&0D80\r\n">>).
-define(EMPTY, <<"##0087QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=4;CP=&&&&60C0\r\n">>).
-define(RESP,  <<"##0087QN=20240101123045123;ST=32;CN=9014;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=4;CP=&&&&B681\r\n">>).

crc16_empty_is_ffff(_) ->
    ?assertEqual(16#FFFF, hj212_codec:crc16(<<>>)).

crc16_known_vector(_) ->
    %% HJ 212-2017 Appendix A worked example: the segment below prints CRC 1C80.
    %% This is the authoritative check value -- it is reproduced ONLY by the
    %% standard's `(crc >> 8) ^ byte' form, NOT canonical Modbus (`crc ^= byte').
    %% (The old assertion here pinned 16#4B37 = Modbus, i.e. the bug itself; real
    %%  third-party frames -- see test/protocol-compatibility/s13/thirdparty --
    %%  are what exposed it.)
    StdSeg = <<"QN=20160801085857223;ST=32;CN=1062;PW=100000;"
               "MN=010000A8900016F000169DC0;Flag=5;CP=&&RtdInterval=30&&">>,
    ?assertEqual(16#1C80, hj212_codec:crc16(StdSeg)).

decodes_upload_frame(_) ->
    {ok, P, <<>>} = hj212_codec:decode(?UPLOAD),
    ?assertEqual(<<"##">>, maps:get(header, P)),
    ?assertEqual(141, maps:get(length, P)),
    ?assertEqual(16#E981, maps:get(crc, P)),
    ?assertEqual(<<"QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=5;CP=&&DataTime=20240101123045;"
                 "a21001-Rtd=25.40,a21001-Flag=N&&">>, maps:get(segment, P)),
    ?assertEqual(<<"20240101123045123">>, maps:get(qn, P)),
    ?assertEqual(<<"32">>, maps:get(st, P)),
    ?assertEqual(<<"2011">>, maps:get(cn, P)),
    ?assertEqual(<<"123456">>, maps:get(pw, P)),
    ?assertEqual(<<"010000A8900016F000169DC0">>, maps:get(mn, P)),
    ?assertEqual(5, maps:get(flag, P)),
    ?assertEqual(#{a => true, d => false, v0 => true, version => 2017},
                 maps:get(flags, P)),
    ?assertEqual(undefined, maps:get(pnum, P)),
    ?assertEqual(undefined, maps:get(pno, P)).

parses_data_area(_) ->
    {ok, P, <<>>} = hj212_codec:decode(?UPLOAD),
    ?assertEqual([{<<"DataTime">>, <<"20240101123045">>},
                  {<<"a21001-Rtd">>, <<"25.40">>},
                  {<<"a21001-Flag">>, <<"N">>}],
                 maps:get(cp, P)),
    ?assertEqual(<<"DataTime=20240101123045;a21001-Rtd=25.40,a21001-Flag=N">>,
                 maps:get(cp_raw, P)),
    ?assertEqual(<<"20240101123045">>, maps:get(data_time, P)),
    ?assertEqual(<<"010000A8900016F000169DC0">>,
                 proplists:get_value(<<"MN">>, maps:get(fields, P))).

parses_empty_cp(_) ->
    {ok, P, <<>>} = hj212_codec:decode(?EMPTY),
    ?assertEqual([], maps:get(cp, P)),
    ?assertEqual(<<>>, maps:get(cp_raw, P)).

parses_multipart_fields(_) ->
    {ok, P, <<>>} = hj212_codec:decode(?MULTI),
    ?assertEqual(6, maps:get(flag, P)),
    ?assertEqual(#{a => false, d => true, v0 => true, version => 2017},
                 maps:get(flags, P)),
    ?assertEqual(<<"2">>, maps:get(pnum, P)),
    ?assertEqual(<<"1">>, maps:get(pno, P)).

rejects_bad_crc(_) ->
    <<Head:147/binary, _BadCrc:4/binary, _Footer:2/binary>> = ?UPLOAD,
    ?assertEqual({error, bad_crc},
                 hj212_codec:decode(<<Head/binary, "0000\r\n">>)).

reports_more_when_truncated(_) ->
    Part = binary:part(?UPLOAD, 0, 5),
    ?assertEqual(more, hj212_codec:frame_size(Part)),
    ?assertEqual(more, hj212_codec:decode(Part)).

rejects_bad_header(_) ->
    ?assertEqual({error, bad_header}, hj212_codec:frame_size(<<"xx">>)),
    ?assertEqual({error, bad_header}, hj212_codec:decode(<<"xx">>)).

rejects_non_digit_length(_) ->
    ?assertEqual({error, bad_length},
                 hj212_codec:frame_size(<<"##00x1rest">>)).

encode_roundtrips(_) ->
    lists:foreach(
      fun(Frame) ->
              {ok, P, <<>>} = hj212_codec:decode(Frame),
              ?assertEqual(Frame, hj212_codec:encode(P))
      end, [?UPLOAD, ?NOACK, ?MULTI, ?EMPTY, ?RESP]).

response_is_9014(_) ->
    {ok, P, <<>>} = hj212_codec:decode(?UPLOAD),
    ?assertEqual({ok, ?RESP}, hj212_codec:response(P)).

no_response_without_a_bit(_) ->
    {ok, P, <<>>} = hj212_codec:decode(?NOACK),
    ?assertEqual(ignore, hj212_codec:response(P)).

response_ignores_response_commands(_) ->
    P = hj212_codec:parse_segment(
          <<"QN=20240101123045123;ST=32;CN=9014;PW=123456;"
            "MN=010000A8900016F000169DC0;Flag=5;CP=&&&&">>),
    ?assertEqual(ignore, hj212_codec:response(P)).

response_requires_identity(_) ->
    P = hj212_codec:parse_segment(
          <<"QN=20240101123045123;ST=32;CN=2011;Flag=5;CP=&&&&">>),
    ?assertEqual(ignore, hj212_codec:response(P)).

roundtrips_utf8_value(_) ->
    Seg = <<"QN=20240101123045123;ST=32;CN=2011;PW=123456;"
            "MN=010000A8900016F000169DC0;Flag=4;"
            "CP=&&DataTime=20240101123045;Info=中文&&">>,
    Bin = hj212_codec:encode(#{segment => Seg}),
    {ok, P, <<>>} = hj212_codec:decode(Bin),
    ?assertEqual(byte_size(Seg), maps:get(length, P)),
    ?assertEqual(<<"中文">>,
                 proplists:get_value(<<"Info">>, maps:get(cp, P))).