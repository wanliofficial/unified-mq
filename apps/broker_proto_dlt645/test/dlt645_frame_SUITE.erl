%% @doc `dlt645_frame': TCP stream framing under coalescing, splitting,
%% noise/preamble, corrupt frames and size limits.
-module(dlt645_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [splits_two_frames_in_one_chunk,
          reassembles_a_frame_across_chunks,
          resyncs_after_garbage,
          skips_fe_preamble,
          drops_bad_checksum_and_keeps_next,
          reports_more_for_partial_header,
          rejects_oversized_frame,
          drops_garbage_when_buffer_exceeds_limit].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

-define(READ_DATA, <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#11,16#04,
                     16#33,16#33,16#33,16#33,16#E7,16#16>>).
-define(DATA, <<0,0,0,0>>).

splits_two_frames_in_one_chunk(_) ->
    {Frames, Rest} = dlt645_frame:push(
                       <<>>, <<?READ_DATA/binary, ?READ_DATA/binary>>, 267),
    ?assertEqual(2, length(Frames)),
    ?assertEqual(<<>>, Rest),
    [?assertEqual(?DATA, maps:get(data, F)) || F <- Frames].

reassembles_a_frame_across_chunks(_) ->
    <<A:5/binary, B/binary>> = ?READ_DATA,
    {[], Rest0} = dlt645_frame:push(<<>>, A, 267),
    {[P], <<>>} = dlt645_frame:push(Rest0, B, 267),
    ?assertEqual(?DATA, maps:get(data, P)).

resyncs_after_garbage(_) ->
    {[P], <<>>} = dlt645_frame:push(<<16#DE,16#AD,16#BE,16#EF>>,
                                    ?READ_DATA, 267),
    ?assertEqual(?DATA, maps:get(data, P)).

skips_fe_preamble(_) ->
    Preamble = <<16#FE,16#FE,16#FE,16#FE>>,
    {[P], <<>>} = dlt645_frame:push(<<>>, <<Preamble/binary, ?READ_DATA/binary>>,
                                    267),
    ?assertEqual(?DATA, maps:get(data, P)).

drops_bad_checksum_and_keeps_next(_) ->
    <<Head:14/binary, _Cs, 16#16>> = ?READ_DATA,
    Bad = <<Head/binary, 16#00, 16#16>>,
    {[P], <<>>} = dlt645_frame:push(<<>>, <<Bad/binary, ?READ_DATA/binary>>, 267),
    ?assertEqual(?DATA, maps:get(data, P)).

reports_more_for_partial_header(_) ->
    Partial = <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#11>>,
    ?assertEqual({[], Partial}, dlt645_frame:push(<<>>, Partial, 267)).

rejects_oversized_frame(_) ->
    %% Complete 10-byte header claiming data_len 255 -> total 267.
    Head = <<16#68,0,0,0,0,0,0,16#68,0,255>>,
    ?assertEqual({error, frame_too_large},
                 dlt645_frame:push(<<>>, Head, 10)).

drops_garbage_when_buffer_exceeds_limit(_) ->
    Garbage = binary:copy(<<16#AA>>, 64),
    ?assertEqual({error, buffer_too_large},
                 dlt645_frame:push(<<>>, Garbage, 267, 32)).