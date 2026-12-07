%% @doc S13 cross-family codec-cost bench.
%%
%% The HJ 212 capacity bench (`hj212_bench') reports the socket-level numbers
%% for one family. The other S13 families are the *same* front-end
%% (ranch listener -> <proto>_conn -> <proto>_publish -> the same kernel seam),
%% so their capacity differs from HJ 212 only by two things: codec cost (this
%% bench) and whether the family answers an uplink (only HJ 212 and SL651 answer
%% a *query*, which is what `hj212_bench' drives). This module closes the
%% codec-cost half of that gap for all ten families in one harness, so the
%% per-frame numbers are measured identically and are directly comparable.
%%
%% For each family it takes the canonical frame its own codec_SUITE proves
%% round-trips (decode -> encode == original), then times, separately:
%%   * decode-only  : `<proto>_codec:decode(Wire)'
%%   * encode-only  : `<proto>_codec:encode(Map)'   (Map pre-decoded once)
%% Both in microseconds per frame. The frames are the suite's own bytes (SL651,
%% DLT376, DLT645, JT808, JT1078 and the four P6-P9 families are the golden
%% vector literals their conformance suites prove round-trip; HJ 212 built by
%% the codec so length + CRC are computed, never hand-written), so what is
%% measured is the codec a real device's bytes would hit.
%%
%% This is NOT part of `rebar3 ct'. It is compiled standalone and run with the
%% project's ebin on the path; it loads no listener and binds no port.
-module(codec_bench).

-export([main/0, run/1, sample_frames/0]).

%% One entry per S13 family: {Name, CodecModule, WireBytes}.
%% WireBytes is the round-trip-proven canonical frame from that family's
%% *_codec_SUITE. HJ 212 is built via encode/1 below (needs computed CRC).
main() ->
    Opts = #{iterations => i("BENCH_CODEC_ITERS", 50000),
             warmup => i("BENCH_CODEC_WARMUP", 2000),
             out_dir => out_dir()},
    run(Opts),
    init:stop().

out_dir() ->
    case os:getenv("BENCH_RESULTS") of
        false -> filename:join(beam_dir(), "results");
        "" -> filename:join(beam_dir(), "results");
        P -> P
    end.

beam_dir() ->
    case code:which(?MODULE) of
        Path when is_list(Path) -> filename:dirname(Path);
        _ -> "."
    end.

run(Opts) ->
    OutDir = maps:get(out_dir, Opts),
    ok = filelib:ensure_dir(filename:join(OutDir, "x")),
    Iters = maps:get(iterations, Opts),
    Warm = maps:get(warmup, Opts),
    SFrames = sample_frames(),
    %% Sanity: every frame must decode and round-trip, else the numbers are void.
    Prepared = [{Name, Codec, Wire, prep(Codec, Wire)}
                || {Name, Codec, Wire} <- SFrames],
    [begin
         _ = time(fun() -> Codec:decode(Wire) end, Warm),      %% warm decode
         _ = time(fun() -> Codec:encode(Map) end, Warm)        %% warm encode
     end || {_Name, Codec, Wire, Map} <- Prepared],
    Rows = [{Name, Codec, byte_size(Wire),
             us(fun() -> Codec:decode(Wire) end, Iters),
             us(fun() -> Codec:encode(Map) end, Iters)}
            || {Name, Codec, Wire, Map} <- Prepared],
    Meta = #{machine => machine(), otp => erlang:system_info(otp_release),
             erts => erlang:system_info(version),
             iterations => Iters, warmup => Warm},
    write_json(filename:join(OutDir, "codec_cost.json"), Meta, Rows),
    print(Meta, Rows),
    ok.

prep(Codec, Wire) ->
    {ok, Map, <<>>} = Codec:decode(Wire),
    Wire = Codec:encode(Map),          %% assert round-trip
    Map.

%% A family's canonical frame. SL651/DLT376/DLT645/JT808/JT1078 and the four
%% P6-P9 families are the literal sample bytes their codec_SUITE (or the
%% conformance golden vector set) proves round-trip; HJ 212 is built by the
%% codec (length + CRC computed, never hand-written) exactly as a station would
%% emit.
sample_frames() ->
    [ {sl651, sl651_codec, sl651_frame()}
    , {dlt376, dlt376_codec, dlt376_frame()}
    , {dlt645, dlt645_codec, dlt645_frame()}
    , {jt808, jt808_codec, jt808_frame()}
    , {jt1078, jt1078_codec, jt1078_frame()}
    , {jt809, jt809_codec, jt809_frame()}
    , {jt905, jt905_codec, jt905_frame()}
    , {jt32960, jt32960_codec, jt32960_frame()}
    , {jtactive, jtactive_codec, jtactive_frame()}
    , {hj212, hj212_codec, hj212_frame()} ].

sl651_frame() ->
    <<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,
      16#00,16#00,16#32,16#00,16#03,16#02,
      16#01,16#02,16#03,16#03,16#2c,16#7a>>.

dlt376_frame() ->
    <<16#68,16#28,16#00,16#28,16#00,16#68,16#41,
      16#12,16#34,16#56,16#78,16#9A, 16#01,16#02,16#03,16#04,
      16#F9,16#16>>.

dlt645_frame() ->
    <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#11,16#04,
      16#33,16#33,16#33,16#33,16#E7,16#16>>.

jt808_frame() ->
    <<16#7E,16#02,16#00,16#40,16#0E, 16#01,
      16#08,16#60,16#12,16#34,16#56,16#78,16#90,16#12,16#34,16#56,
      16#00,16#01,
      0,0,0,0,0,0,0,0,0,0,0,0,0,0,
      16#CC,16#7E>>.

jt1078_frame() ->
    binary:decode_hex(
      list_to_binary("3031636481E20001011234567810011000000000000003E8028000280005000001AABB")).

%% P6-P9: the exact golden-vector literals conformance_golden.erl pins, each
%% already asserted decode_ok + byte-for-byte round-trip by the conformance
%% suites. JT/T 809 uses the 2011 72-byte login (the 2019 8-byte time is
%% config-explicit, so the plain decode/1 measures the 2011 path).

jt809_frame() ->
    binary:decode_hex(
      list_to_binary("5B000000480000008510010133EFB8010000000000270F"
                     "0133EFB832303138303932303132372E302E302E31"
                     "00000000000000000000000000000000000000000000000329"
                     "6A915D")).

jt905_frame() ->
    binary:decode_hex(
      list_to_binary("7E020000271122334455660001000000010000000200BA7F0E07E4F11C003C00"
                     "2110152110100104000004B00202006F0302006F1C7E")).

jt32960_frame() ->
    binary:decode_hex(
      list_to_binary("232307FE3132333435363738390000000000000000010000C9")).

jtactive_frame() ->
    binary:decode_hex(
      list_to_binary("30316364616C61726D2E786C737800000000000000000000000000000000000000"
                     "00000000000000000000000000000000000000000000000001000000050102030405")).

hj212_frame() ->
    %% Built from a real CN=2011 upload segment (the codec suite's ?UPLOAD), so
    %% length + CRC are computed by the codec, never hand-written.
    hj212_codec:encode(#{segment =>
        <<"QN=20240101123045123;ST=32;CN=2011;PW=123456;"
          "MN=010000A8900016F000169DC0;Flag=4;"
          "CP=&&DataTime=20240101123045;a21001-Rtd=25.40,a21001-Flag=N&&">>}).

%% ---- timing helpers -------------------------------------------------------

%% µs per one call, averaged over Iters.
time(Fun, Iters) ->
    {S, _} = statistics(wall_clock),
    [Fun() || _ <- lists:seq(1, Iters)],
    {E, _} = statistics(wall_clock),
    (E - S) * 1000 / Iters.   %% wall_clock is ms; -> µs

us(Fun, Iters) ->
    erlang:garbage_collect(),
    time(Fun, Iters).

machine() ->
    {ok, N} = inet:gethostname(),
    lists:flatten(io_lib:format("~s/~s", [N, erlang:system_info(system_architecture)])).

print(Meta, Rows) ->
    io:format("~n== S13 codec cost (~p iters, ~s) ==~n",
              [maps:get(iterations, Meta), maps:get(otp, Meta)]),
    io:format("~-8s ~-10s ~8s ~12s ~12s~n",
              ["family", "codec", "bytes", "decode_us", "encode_us"]),
    [io:format("~-8s ~-10s ~8w ~12.2f ~12.2f~n",
               [Name, Codec, Sz, Dec, Enc])
     || {Name, Codec, Sz, Dec, Enc} <- Rows],
    io:format("~n").

%% ---- JSON emission --------------------------------------------------------

write_json(Path, Meta, Rows) ->
    Doc = #{<<"machine">> => list_to_binary(maps:get(machine, Meta)),
            <<"otp">> => list_to_binary(maps:get(otp, Meta)),
            <<"erts">> => list_to_binary(maps:get(erts, Meta)),
            <<"iterations">> => maps:get(iterations, Meta),
            <<"warmup">> => maps:get(warmup, Meta),
            <<"families">> =>
                [#{<<"family">> => atom_to_binary(Name, utf8),
                   <<"codec">> => atom_to_binary(Codec, utf8),
                   <<"frame_bytes">> => Sz,
                   <<"decode_us_per_frame">> => Dec,
                   <<"encode_us_per_frame">> => Enc}
                 || {Name, Codec, Sz, Dec, Enc} <- Rows]},
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, json:encode(Doc)),
    io:format("[codec_bench] wrote ~s~n", [Path]).

%% ---- int helpers ----------------------------------------------------------
i(K, D) ->
    case os:getenv(K) of
        false -> D;
        "" -> D;
        S -> list_to_integer(S)
    end.
