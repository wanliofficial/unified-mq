%% @doc `jtactive_codec': the `30 31 63 64' attachment layout, file-name
%% padding, offset/length and encode/decode round-trips. The vector is the one
%% committed by the reference C# `JTActiveSafety.Protocol.Test'.
-module(jtactive_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [decodes_reference_vector,
          encode_matches_reference_vector,
          trim_filename_strips_padding,
          reports_more_without_full_header,
          reports_more_when_body_incomplete,
          rejects_bad_header,
          zero_length_body_roundtrip,
          multiple_offsets_of_one_file].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

%% 30 31 63 64 | "alarm.xlsx" + 40 NUL | offset=1 | length=5 | 01 02 03 04 05
reference() ->
    <<16#30,16#31,16#63,16#64, "alarm.xlsx", 0:320,
      1:32, 5:32, 1,2,3,4,5>>.

decodes_reference_vector(_) ->
    {ok, P, <<>>} = jtactive_codec:decode(reference()),
    ?assertEqual(<<"alarm.xlsx">>, maps:get(file_name_trimmed, P)),
    ?assertEqual(1, maps:get(offset, P)),
    ?assertEqual(5, maps:get(length, P)),
    ?assertEqual(<<1,2,3,4,5>>, maps:get(body, P)),
    ?assertEqual(67, maps:get(wire_length, P)).

encode_matches_reference_vector(_) ->
    {ok, P, <<>>} = jtactive_codec:decode(reference()),
    ?assertEqual(reference(),
                 jtactive_codec:encode(#{file_name => maps:get(file_name, P),
                                         offset => maps:get(offset, P),
                                         body => maps:get(body, P)})).

trim_filename_strips_padding(_) ->
    ?assertEqual(<<"alarm.xlsx">>,
                 jtactive_codec:trim_filename(<<"alarm.xlsx", (binary:copy(<<0>>, 40))/binary>>)),
    ?assertEqual(<<>>, jtactive_codec:trim_filename(binary:copy(<<0>>, 50))).

reports_more_without_full_header(_) ->
    ?assertEqual(more, jtactive_codec:decode(binary:part(reference(), 0, 30))).

reports_more_when_body_incomplete(_) ->
    ?assertEqual(more, jtactive_codec:decode(binary:part(reference(), 0, 64))).

rejects_bad_header(_) ->
    ?assertEqual({error, bad_header}, jtactive_codec:decode(<<"xxxx", 0, 0>>)).

zero_length_body_roundtrip(_) ->
    Frame = jtactive_codec:encode(#{file_name => <<"empty.bin">>,
                                    offset => 0,
                                    body => <<>>}),
    ?assertEqual(62, byte_size(Frame)),
    {ok, P, <<>>} = jtactive_codec:decode(Frame),
    ?assertEqual(<<"empty.bin">>, maps:get(file_name_trimmed, P)),
    ?assertEqual(0, maps:get(length, P)),
    ?assertEqual(<<>>, maps:get(body, P)).

multiple_offsets_of_one_file(_) ->
    A = jtactive_codec:encode(#{file_name => <<"file.bin">>,
                                offset => 0,
                                body => <<"0123456789">>}),
    B = jtactive_codec:encode(#{file_name => <<"file.bin">>,
                                offset => 10,
                                body => <<"abcdefghij">>}),
    {ok, PA, Rest} = jtactive_codec:decode(<<A/binary, B/binary>>),
    {ok, PB, <<>>} = jtactive_codec:decode(Rest),
    ?assertEqual(0, maps:get(offset, PA)),
    ?assertEqual(10, maps:get(offset, PB)),
    ?assertEqual(<<"file.bin">>, maps:get(file_name_trimmed, PB)).
