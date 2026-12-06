%% @doc S13 third-party conformance scaffold: pin the SERVER-side wire contract
%% for all six industry-protocol front-ends as golden vectors.
%%
%% Why this exists. S13 ships six front-ends (SL651, HJ 212, DL/T 376, DL/T 645,
%% JT/T 808, JT/T 1078) but has NO third-party client evidence -- no real
%% Java/Go reference terminal or SDK has been run against them. That gap is
%% declared honestly in the ADRs and reports; it is not closed here, because
%% closing it requires an external client this environment does not have.
%%
%% What this harness does instead: it captures the contract a conformant client
%% MUST interoperate with, produced entirely from the shipped codecs -- the same
%% code the listeners run. For each protocol it records, from one canonical
%% sample frame (taken verbatim from that protocol's codec_SUITE):
%%
%%   * inbound  -- the exact wire bytes the front-end accepts, and the parse map
%%                 it extracts from them (the "what we understood" contract);
%%   * round-trip -- re-encoding the parse map, and whether it reproduces the
%%                 sample byte-for-byte (a stable, invertible codec);
%%   * outbound -- for the two replying families, the exact bytes the front-end
%%                 sends back (SL651 EOT confirm, HJ 212 CN=9014 answer);
%%   * destination -- the topic the front-end routes the decoded frame to.
%%
%% These golden vectors are the agreement point: a Java/Go client is conformant
%% iff it produces these inbound bytes and interprets these outbound bytes the
%% same way. golden_vectors.json is what you hand an implementer; the checklist
%% in README.md is what you fill in once a real client runs.
%%
%% NOT part of rebar3 ct: pure codec-level, boots nothing, binds nothing.
-module(conformance_golden).

-export([main/0, run/1]).

main() ->
    run(#{out_dir => out_dir()}),
    init:stop().

out_dir() ->
    case os:getenv("CONF_RESULTS") of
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
    Protocols = [sl651(), hj212(), dlt376(), dlt645(), jt808(), jt1078()],
    Matched = vectors(Protocols),
    File = filename:join(OutDir, "golden_vectors.json"),
    ok = file:write_file(File, json(vectors_doc(Matched))),
    io:format("[conf] wrote ~s~n", [File]),
    lists:foreach(
      fun({Name, V}) ->
              io:format("[conf] ~s: decode=~p roundtrip=~p dest=~s~n",
                        [Name,
                         maps:get("decode_ok", V),
                         maps:get("round_trip_ok", V),
                         maps:get("destination", V)])
      end, Matched).

vectors(Protocols) ->
    lists:map(fun({Name, Spec}) -> {Name, vector(Name, Spec)} end, Protocols).

%% Each protocol's golden vector, derived from its own codec + sample.
vector(Name, Spec) ->
    Sample = maps:get(sample, Spec),
    Source = maps:get(source, Spec),
    Decode = maps:get(decode, Spec),
    Reencode = maps:get(reencode, Spec),
    Dest = maps:get(destination, Spec),
    Reply = maps:get(reply, Spec),
    Decoded = Decode(Sample),
    Reencoded = Reencode(Decoded),
    #{"protocol" => atom_to_binary(Name, utf8),
      "sample_source" => Source,
      "inbound_hex" => hex(Sample),
      "decode_ok" => decode_ok(Decoded),
      "decoded" => decoded_json(Decoded),
      "round_trip_ok" => round_trip(Sample, Reencoded),
      "reencoded_hex" => hex(Reencoded),
      "destination" => Dest(Decoded),
      "outbound_reply_hex" => reply_hex(Reply(Decoded))}.

%%%_* Protocols ------------------------------------------------------------

sl651() ->
    Sample = <<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,
               16#00,16#00,16#32,16#00,16#03,16#02,
               16#01,16#02,16#03,16#03,16#2c,16#7a>>,
    {sl651,
     #{sample => Sample,
       source => <<"apps/broker_proto_sl651/test/sl651_codec_SUITE.erl TIMING">>,
       decode => fun sl651_decode/1,
       reencode => fun sl651_reencode/1,
       destination => fun({ok, F}) -> sl651_publish:destination(F);
                         (_) -> null end,
       reply => fun({ok, F}) -> sl651_codec:confirm(F, eot);
                   (_) -> <<>> end}}.

hj212() ->
    Sample = <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
               "MN=010000A8900016F000169DC0;Flag=5;CP=&&DataTime=20240101123045;"
               "a21001-Rtd=25.40,a21001-Flag=N&&101F\r\n">>,
    {hj212,
     #{sample => Sample,
       source => <<"apps/broker_proto_hj212/test/hj212_codec_SUITE.erl UPLOAD">>,
       decode => fun hj212_decode/1,
       reencode => fun hj212_reencode/1,
       destination => fun({ok, P}) -> hj212_publish:destination(P);
                         (_) -> null end,
       reply => fun({ok, P}) ->
                        case hj212_codec:response(P) of
                            {ok, Bin} -> Bin;
                            ignore -> <<>>
                        end;
                   (_) -> <<>> end}}.

dlt376() ->
    Sample = <<16#68,16#28,16#00,16#28,16#00,16#68,16#41,
               16#12,16#34,16#56,16#78,16#9A,16#01,16#02,16#03,16#04,
               16#F9,16#16>>,
    {dlt376,
     #{sample => Sample,
       source => <<"apps/broker_proto_dlt376/test/dlt376_codec_SUITE.erl SYNTH_A">>,
       decode => fun dlt376_decode/1,
       reencode => fun dlt376_reencode/1,
       destination => fun({ok, P}) -> dlt376_publish:destination(P);
                         (_) -> null end,
       reply => fun(_) -> <<>> end}}.

dlt645() ->
    Sample = <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#11,16#04,
               16#33,16#33,16#33,16#33,16#E7,16#16>>,
    {dlt645,
     #{sample => Sample,
       source => <<"apps/broker_proto_dlt645/test/dlt645_codec_SUITE.erl READ_DATA">>,
       decode => fun dlt645_decode/1,
       reencode => fun dlt645_reencode/1,
       destination => fun({ok, P}) -> dlt645_publish:destination(P);
                         (_) -> null end,
       reply => fun(_) -> <<>> end}}.

jt808() ->
    Sample = <<16#7E,16#02,16#00,16#00,16#0E,16#01,16#39,16#12,16#34,16#56,16#78,
               16#00,16#01,
               0,0,0,0,0,0,0,0,0,0,0,0,0,0,
               16#3D,16#7E>>,
    {jt808,
     #{sample => Sample,
       source => <<"apps/broker_proto_jt808/test/jt808_codec_SUITE.erl LOC2013">>,
       decode => fun jt808_decode/1,
       reencode => fun jt808_reencode/1,
       destination => fun({ok, P}) -> jt808_publish:destination(P);
                         (_) -> null end,
       reply => fun(_) -> <<>> end}}.

jt1078() ->
    Sample = binary:decode_hex(
               <<"3031636481E20001011234567810011000000000000003E8028000280005000001AABB">>),
    {jt1078,
     #{sample => Sample,
       source => <<"apps/broker_proto_jt1078/test/jt1078_codec_SUITE.erl VIDEO_P">>,
       decode => fun jt1078_decode/1,
       reencode => fun(_) -> <<>> end,
       destination => fun({ok, P}) -> jt1078_publish:destination(blob(P));
                         (_) -> null end,
       reply => fun(_) -> <<>> end}}.

%% jt1078_publish:destination/1 keys off sim_hex; the conn derives it from the
%% raw sim bytes. Mirror that so the recorded destination is the real one.
blob(P) when is_map(P) ->
    P#{sim_hex => binary:encode_hex(maps:get(sim, P, <<>>))};
blob(_) -> #{}.

%%%_* Decode / reencode wrappers -------------------------------------------

sl651_decode(S) ->
    case sl651_codec:decode(S) of
        {ok, F, <<>>} -> {ok, F};
        Other -> Other
    end.
sl651_reencode({ok, F}) -> sl651_codec:encode(F);
sl651_reencode(_) -> <<>>.

hj212_decode(S) ->
    case hj212_codec:decode(S) of
        {ok, P, <<>>} -> {ok, P};
        Other -> Other
    end.
hj212_reencode({ok, P}) -> hj212_codec:encode(P);
hj212_reencode(_) -> <<>>.

dlt376_decode(S) ->
    case dlt376_codec:decode(S) of
        {ok, P, <<>>} -> {ok, P};
        Other -> Other
    end.
dlt376_reencode({ok, P}) -> dlt376_codec:encode(P);
dlt376_reencode(_) -> <<>>.

dlt645_decode(S) ->
    case dlt645_codec:decode(S) of
        {ok, P, <<>>} -> {ok, P};
        Other -> Other
    end.
dlt645_reencode({ok, P}) -> dlt645_codec:encode(P);
dlt645_reencode(_) -> <<>>.

jt808_decode(S) ->
    case jt808_codec:decode(S) of
        {ok, P, <<>>} -> {ok, P};
        Other -> Other
    end.
jt808_reencode({ok, P}) -> jt808_codec:encode(P);
jt808_reencode(_) -> <<>>.

jt1078_decode(S) ->
    case jt1078_codec:decode(S) of
        {ok, P, <<>>} -> {ok, P};
        Other -> Other
    end.

%%%_* Result shaping -------------------------------------------------------

decode_ok({ok, _}) -> true;
decode_ok(_) -> false.

decoded_json({ok, P}) -> P;
decoded_json(Other) -> Other.

round_trip(Sample, Reencoded) -> Sample =:= Reencoded.

reply_hex(<<>>) -> null;
reply_hex(Bin) when is_binary(Bin) -> hex(Bin);
reply_hex(_) -> null.

hex(Bin) when is_binary(Bin) ->
    string:uppercase(binary:encode_hex(Bin));
hex(_) -> null.

%%%_* JSON ----------------------------------------------------------------

vectors_doc(Matched) ->
    #{"generated_at" => iso8601(),
      "otp_release" => list_to_binary(erlang:system_info(otp_release)),
      "note" => <<"server-side wire contract from the shipped codecs; "
                  "NO third-party client has run against these front-ends">>,
      "vectors" => maps:from_list(Matched)}.

json(M) when is_map(M) ->
    Pairs = [["  ", quote(K), ": ", json(V)]
             || {K, V} <- lists:sort(maps:to_list(M))],
    [$\{, $\n, join(Pairs, ",\n"), $\n, $\}];
json(L) when is_list(L) ->
    [$\[, join([json(E) || E <- L], ", "), $\]];
json(T) when is_tuple(T) ->
    json(tuple_to_list(T));
json(B) when is_binary(B) -> quote(B);
json(true) -> "true";
json(false) -> "false";
json(N) when is_integer(N) -> integer_to_list(N);
json(F) when is_float(F) -> float_to_list(F, [{decimals, 3}]);
json(A) when is_atom(A) -> quote(atom_to_binary(A, utf8)).

quote(S) ->
    Bin = to_binary(S),
    Esc = << <<(escape(C))/binary>> || <<C>> <= Bin >>,
    [$\", Esc, $\"].

%% Protocol bytes are frequently not printable text (CRC bytes, media bodies,
%% BCD addresses). Emitting them raw produces invalid UTF-8 in the JSON. So a
%% binary is only emitted as a JSON string when every byte is a printable ASCII
%% codepoint; otherwise it is hex-encoded and wrapped so a reader can tell the
%% two apart. Atoms are always their (printable) name.
to_binary(B) when is_binary(B) -> B;
to_binary(L) when is_list(L) -> list_to_binary(L);
to_binary(A) when is_atom(A) -> atom_to_binary(A, utf8).

escape(C) when C =:= $\" -> <<"\\\"">>;
escape(C) when C =:= $\\ -> <<"\\\\">>;
escape(C) when C >= 16#20, C =< 16#7E -> <<C>>;
escape(C) -> hexbyte(C).

%% Non-printable byte as `\u00NN`: valid JSON, lossless (each escape is one byte).
hexbyte(C) -> <<$\\, $u, $0, $0, (hexdigit(C bsr 4)), (hexdigit(C band 16#F))>>.

hexdigit(N) when N < 10 -> $0 + N;
hexdigit(N) when N < 16 -> $A + N - 10.

join([], _Sep) -> "";
join([X], _Sep) -> X;
join([X | Xs], Sep) -> [X, Sep, join(Xs, Sep)].

iso8601() ->
    {{Y, Mo, D}, {H, Mi, Sc}} = calendar:universal_time(),
    unicode:characters_to_binary(
      io_lib:format("~4..0w-~2..0w-~2..0wT~2..0w:~2..0w:~2..0wZ",
                    [Y, Mo, D, H, Mi, Sc])).
