%% @doc Freshness guard for the S13 golden vectors (results/golden_vectors.json).
%%
%% The conformance scaffold pins the SERVER-side wire contract for the industry
%% front-ends as golden vectors: the original six S13 families (SL651, HJ 212,
%% DL/T 376, DL/T 645, JT/T 808, JT/T 1078) plus the four P6-P9 additions
%% (JT/T 809, JT/T 905, GB/T 32960, JTActiveSafety attachment). This suite makes
%% that contract *self-checking*: if a codec changes its decode/re-encode/reply
%% behaviour, the committed golden_vectors.json silently goes stale -- and this
%% suite is the regression guard that fails CI the moment the codecs and the
%% committed artifact diverge.
%%
%% It does NOT boot a broker, bind a port, or run any external client. It
%% re-derives the vectors from the live codecs and diffs them against what is
%% committed in git. Three checks:
%%   1. freshness   -- committed artifact == freshly generated (ignoring the
%%                     timestamp);
%%   2. all_decode  -- every variant decodes_ok;
%%   3. reply_rule  -- the codec-level auto-reply is present exactly where the
%%                     reply rule says it should be (SL651 ETX, HJ 212 A-bit),
%%                     and is null elsewhere -- and for the two replying families
%%                     that recorded reply equals the exact bytes the real
%%                     listener transmits (sl651_conn/hj212_conn send the codec
%%                     output verbatim).
%%
%% NOT part of the production build: lives under test/protocol-compatibility,
%% discovered by rebar3 ct, compiles the sibling conformance_golden module.
-module(s13_conformance_golden_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [freshness, all_decode, reply_rule].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_Tc, Config) -> Config.
end_per_testcase(_Tc, _Config) -> ok.

%% The committed artifact must equal what the current codecs produce, ignoring
%% only the generated_at timestamp. This is the drift guard. The fresh copy is
%% re-derived in memory via conformance_golden:vectors_json/0 -- no scratch
%% file, so the check leaves no untracked artifacts behind.
freshness(_Config) ->
    Committed = read_committed(),
    Fresh = conformance_golden:vectors_json(),
    ?assertEqual(normalize(Committed), normalize(Fresh),
                 "results/golden_vectors.json is stale: the shipped codecs no "
                 "longer reproduce the committed interop contract. Re-run "
                 "test/protocol-compatibility/s13/conformance/run_conformance.sh "
                 "and review the diff before committing it."),
    ok.

%% Every variant must decode from its sample.
all_decode(_Config) ->
    lists:foreach(
      fun(Proto) ->
              maps:foreach(
                fun(Variant, V) ->
                        ?assert(maps:get("decode_ok", V),
                                io_lib:format("~s/~s failed to decode",
                                              [Proto, Variant]))
                end, maps:get(Proto, vectors()))
      end, maps:keys(vectors())),
    ok.

%% The auto-reply is present exactly where the reply rule says, and for the two
%% replying families it equals the exact bytes the real listener transmits.
reply_rule(_Config) ->
    Vs = vectors(),
    %% Present: SL651 ETX-complete uplinks and the HJ 212 A-bit upload.
    ?assertNotEqual(null, maps:get("outbound_reply_hex",
                                   maps:get(<<"timing_etx">>, maps:get(sl651, Vs)))),
    ?assertNotEqual(null, maps:get("outbound_reply_hex",
                                   maps:get(<<"ascii_etx">>, maps:get(sl651, Vs)))),
    ?assertNotEqual(null, maps:get("outbound_reply_hex",
                                   maps:get(<<"upload_cn2011_flag5">>,
                                            maps:get(hj212, Vs)))),
    %% Absent: HJ 212 A-bit-clear frames and the ingest-only families.
    ?assertEqual(null, maps:get("outbound_reply_hex",
                                maps:get(<<"noack_cn2011_flag4">>, maps:get(hj212, Vs)))),
    ?assertEqual(null, maps:get("outbound_reply_hex",
                                maps:get(<<"multi_cn2051_flag6">>, maps:get(hj212, Vs)))),
    ?assertEqual(null, maps:get("outbound_reply_hex",
                                maps:get(<<"m3_packet_reassembly">>, maps:get(sl651, Vs)))),
    %% The recorded reply is the codec output the listener sends verbatim.
    ?assertEqual(sl651_codec:confirm(sl651_decode_sample(<<"timing_etx">>), eot),
                 reply_binary(reply_hex(sl651, <<"timing_etx">>, Vs))),
    ?assertEqual(hj212_reply(hj212_decode_sample(<<"upload_cn2011_flag5">>)),
                 reply_binary(reply_hex(hj212, <<"upload_cn2011_flag5">>, Vs))),
    %% The four P6-P9 additions are ingest-only: no codec-level reply on any
    %% vector, so every outbound_reply_hex must be null.
    lists:foreach(
      fun(Proto) ->
              maps:foreach(
                fun(Variant, V) ->
                        ?assertEqual(null, maps:get("outbound_reply_hex", V),
                                     io_lib:format("~s/~s must not reply",
                                                   [Proto, Variant]))
                end, maps:get(Proto, Vs))
      end, [jt809, jt905, jt32960, jtactive]),
    ok.

%% Pull the recorded outbound reply hex out of a variant map.
reply_hex(Proto, Variant, Vs) ->
    maps:get("outbound_reply_hex",
             maps:get(Variant, maps:get(Proto, Vs))).

%%%_* Helpers ---------------------------------------------------------------

%% Path to the committed artifact. CT runs each case from a per-run directory
%% under the repo root (not the root itself), so resolve the root by walking up
%% to the rebar.config sentinel rather than trusting the CWD.
committed_path() ->
    filename:join([find_repo_root(),
                   "test", "protocol-compatibility", "s13", "conformance",
                   "results", "golden_vectors.json"]).

find_repo_root() -> find_repo_root(filename:absname(".")).

find_repo_root(Dir) ->
    case filelib:is_regular(filename:join(Dir, "rebar.config")) of
        true -> Dir;
        false ->
            Parent = filename:dirname(Dir),
            case Parent =:= Dir of
                true -> ct:fail({repo_root_not_found, Dir});
                false -> find_repo_root(Parent)
            end
    end.

read_committed() ->
    case file:read_file(committed_path()) of
        {ok, Bin} -> Bin;
        {error, Reason} -> ct:fail({cannot_read_committed_vectors, Reason})
    end.

%% Re-derive the vectors straight from the sibling generator module.
vectors() -> conformance_golden:vectors().

%% Replace the generated_at value with a fixed token so timestamp noise does
%% not register as drift.
normalize(Bin) ->
    Lines = binary:split(Bin, [<<"\n">>], [global]),
    iolist_to_binary(
      [case binary:match(Line, <<"\"generated_at\"">>) of
           nomatch -> [Line, "\n"];
           _ -> [<<"  \"generated_at\": \"NORMALIZED\"\n">>]
       end || Line <- Lines]).

reply_binary(null) -> null;
reply_binary(Hex) when is_binary(Hex) -> binary:decode_hex(Hex).

%% Re-decode a committed sample so the reply-equality check uses the live codec.
sl651_decode_sample(Variant) ->
    Sample = inbound_sample(sl651, Variant),
    case sl651_codec:decode(Sample) of
        {ok, F, <<>>} -> F;
        Other -> ct:fail({sl651_sample_decode, Variant, Other})
    end.

hj212_decode_sample(Variant) ->
    Sample = inbound_sample(hj212, Variant),
    case hj212_codec:decode(Sample) of
        {ok, P, <<>>} -> P;
        Other -> ct:fail({hj212_sample_decode, Variant, Other})
    end.

inbound_sample(Proto, Variant) ->
    Hex = maps:get("inbound_hex", variant(Proto, Variant)),
    binary:decode_hex(Hex).

variant(Proto, Variant) ->
    maps:get(Variant, maps:get(Proto, vectors())).

%% hj212_decode_sample returns the packet map directly, so this helper takes
%% the map -- unlike the generator's hj212_reply/1 which is applied to {ok, P}.
hj212_reply(P) ->
    case hj212_codec:response(P) of
        {ok, Bin} -> Bin;
        ignore -> null
    end.
