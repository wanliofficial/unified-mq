%% @doc ADR-049: JWT verification rules, pinned against the official vectors.
%%
%% Two layers are exercised separately:
%%
%%   * the **signature layer** against RFC 7515 A.2 (RS256), A.3 (ES256) and
%%     RFC 8037 A.4 (EdDSA), using the exact keys/signatures from the RFCs;
%%   * the **header/claim layer** end-to-end with tokens signed by the RFC A.2
%%     RSA private key, so every rejection is a real signature over real claims
%%     (no mocked verification path).
%%
%% Mutation checks referenced by the ADR: dropping an algorithm from the
%% allowlist turns the matching end-to-end case red; letting a missing tenant
%% fall back to `default_tenant' turns `tenant_missing_*' red; skipping `aud'
%% turns `aud_mismatch_*' red.
-module(broker_security_jwt_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("stdlib/include/assert.hrl").
-include_lib("public_key/include/public_key.hrl").

-define(ISS, <<"https://idp.example">>).
-define(AUD, <<"unifiedmq">>).

%%%_* CT plumbing ----------------------------------------------------------

all() ->
    [rfc7515_a2_rs256_vector_verifies,
     rfc7515_a2_rs256_tampered_signature_is_rejected,
     rfc7515_a2_rs256_tampered_payload_is_rejected,
     rfc7515_a3_es256_vector_verifies,
     rfc7515_a3_es256_tampered_signature_is_rejected,
     rfc8037_a4_eddsa_vector_verifies,
     rfc8037_a4_eddsa_tampered_signature_is_rejected,
     es256_end_to_end_verifies,
     eddsa_end_to_end_verifies,
     alg_none_is_rejected,
     alg_hs256_is_rejected,
     b64_false_is_rejected,
     crit_non_empty_is_rejected,
     embedded_jwk_does_not_supply_the_key,
     jku_header_is_ignored,
     valid_token_authenticates,
     exp_past_beyond_skew_is_expired,
     exp_within_skew_is_accepted,
     exp_missing_is_invalid,
     nbf_future_beyond_skew_is_expired,
     nbf_within_skew_is_accepted,
     iss_mismatch_is_invalid,
     aud_missing_is_invalid,
     aud_mismatch_is_invalid,
     aud_list_containing_is_accepted,
     sub_missing_is_invalid,
     sub_empty_is_invalid,
     tenant_missing_is_rejected,
     tenant_empty_is_rejected,
     tenant_non_string_is_rejected,
     tenant_claim_is_configurable,
     issuer_cannot_widen_algorithms,
     unknown_kid_is_reported,
     jwks_unavailable_is_propagated,
     single_key_without_kid_is_accepted,
     multiple_keys_without_kid_is_rejected,
     kid_selects_among_keys,
     looks_like_jwt_accepts_compact_jws,
     looks_like_jwt_rejects_opaque_tokens].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

%%%_* RFC 7515 A.2 (RS256) ------------------------------------------------

rfc7515_a2_rs256_vector_verifies(_Config) ->
    Key = rsa_verify_key(),
    Input = rfc_rs_input(),
    ?assert(broker_security_jwt:verify_signature(
              <<"RS256">>, Input, rfc_rs_sig(), Key)).

rfc7515_a2_rs256_tampered_signature_is_rejected(_Config) ->
    Key = rsa_verify_key(),
    Input = rfc_rs_input(),
    <<First, Rest/binary>> = rfc_rs_sig(),
    Tampered = <<(First bxor 16#01), Rest/binary>>,
    ?assertNot(broker_security_jwt:verify_signature(
                 <<"RS256">>, Input, Tampered, Key)).

rfc7515_a2_rs256_tampered_payload_is_rejected(_Config) ->
    Key = rsa_public_key(),
    Input = <<(rfc_rs_input())/binary, "x">>,
    ?assertNot(broker_security_jwt:verify_signature(
                 <<"RS256">>, Input, rfc_rs_sig(), Key)).

%%%_* RFC 7515 A.3 (ES256) ------------------------------------------------

rfc7515_a3_es256_vector_verifies(_Config) ->
    Key = es_public_key(rfc_es_x(), rfc_es_y()),
    ?assert(broker_security_jwt:verify_signature(
              <<"ES256">>, rfc_es_input(), rfc_es_sig(), Key)).

rfc7515_a3_es256_tampered_signature_is_rejected(_Config) ->
    Key = es_public_key(rfc_es_x(), rfc_es_y()),
    <<First, Rest/binary>> = rfc_es_sig(),
    Tampered = <<(First bxor 16#01), Rest/binary>>,
    ?assertNot(broker_security_jwt:verify_signature(
                 <<"ES256">>, rfc_es_input(), Tampered, Key)).

%%%_* RFC 8037 A.4 (EdDSA) ------------------------------------------------

rfc8037_a4_eddsa_vector_verifies(_Config) ->
    Key = #{kty => 'OKP', key => b64u_decode(rfc_ed_x())},
    ?assert(broker_security_jwt:verify_signature(
              <<"EdDSA">>, rfc_ed_input(), rfc_ed_sig(), Key)).

rfc8037_a4_eddsa_tampered_signature_is_rejected(_Config) ->
    Key = #{kty => 'OKP', key => b64u_decode(rfc_ed_x())},
    <<First, Rest/binary>> = rfc_ed_sig(),
    Tampered = <<(First bxor 16#01), Rest/binary>>,
    ?assertNot(broker_security_jwt:verify_signature(
                 <<"EdDSA">>, rfc_ed_input(), Tampered, Key)).

%%%_* Locally generated keys (end-to-end, allowlist mutation) -------------

es256_end_to_end_verifies(_Config) ->
    {Pub, Priv} = crypto:generate_key(ecdh, secp256r1),
    Token = sign_es256(valid_claims(), Priv),
    ?assertMatch({ok, #{principal := <<"alice">>}},
                 broker_security_jwt:verify(Token, [cfg()], keyfun([es_jwk_pub(Pub)]))).

eddsa_end_to_end_verifies(_Config) ->
    {Pub, Priv} = crypto:generate_key(eddsa, ed25519),
    Token = sign_eddsa(valid_claims(), Priv),
    JWK = #{<<"kty">> => <<"OKP">>, <<"crv">> => <<"Ed25519">>,
            <<"x">> => b64u(Pub), <<"kid">> => <<"ed1">>, <<"use">> => <<"sig">>},
    ?assertMatch({ok, #{principal := <<"alice">>}},
                 broker_security_jwt:verify(Token, [cfg()], keyfun([JWK]))).

%%%_* Header rules --------------------------------------------------------

alg_none_is_rejected(_Config) ->
    Token = unsigned_token(#{<<"alg">> => <<"none">>}, valid_claims()),
    ?assertMatch({error, jwt_invalid, _}, verify(Token)).

alg_hs256_is_rejected(_Config) ->
    Token = unsigned_token(#{<<"alg">> => <<"HS256">>}, valid_claims()),
    ?assertMatch({error, jwt_invalid, _}, verify(Token)).

b64_false_is_rejected(_Config) ->
    Header = #{<<"alg">> => <<"RS256">>, <<"kid">> => <<"k1">>, <<"b64">> => false},
    Token = sign_rs256(Header, valid_claims()),
    ?assertMatch({error, jwt_invalid, _}, verify(Token)).

crit_non_empty_is_rejected(_Config) ->
    Header = #{<<"alg">> => <<"RS256">>, <<"kid">> => <<"k1">>,
               <<"crit">> => [<<"exp">>]},
    Token = sign_rs256(Header, valid_claims()),
    ?assertMatch({error, jwt_invalid, _}, verify(Token)).

embedded_jwk_does_not_supply_the_key(_Config) ->
    %% Sign with an attacker key, but embed its public JWK in the header. The
    %% verifier must ignore `jwk' and use the configured key, so this fails.
    AttackerPriv = generate_rsa(),
    Header = #{<<"alg">> => <<"RS256">>, <<"kid">> => <<"k1">>,
               <<"jwk">> => rsa_jwk(AttackerPriv)},
    Token = sign_rs256_with(Header, valid_claims(), AttackerPriv),
    ?assertMatch({error, jwt_invalid, _}, verify(Token)).

jku_header_is_ignored(_Config) ->
    %% A bogus `jku' must not change anything: verification still uses the
    %% configured key, so a correctly signed token is accepted.
    Header = #{<<"alg">> => <<"RS256">>, <<"kid">> => <<"k1">>,
               <<"jku">> => <<"https://evil.example/jwks.json">>},
    Token = sign_rs256(Header, valid_claims()),
    ?assertMatch({ok, _}, verify(Token)).

%%%_* Claims --------------------------------------------------------------

valid_token_authenticates(_Config) ->
    {ok, Id} = verify(sign_rs256(default_header(), valid_claims())),
    ?assertEqual(<<"alice">>, maps:get(principal, Id)),
    ?assertEqual(<<"t1">>, maps:get(tenant_id, Id)),
    ?assertEqual(?ISS, maps:get(issuer, Id)),
    ?assertEqual(<<"k1">>, maps:get(kid, Id)),
    ?assertEqual(<<"RS256">>, maps:get(alg, Id)).

exp_past_beyond_skew_is_expired(_Config) ->
    Claims = (valid_claims())#{<<"exp">> => now_s() - 120},
    ?assertMatch({error, jwt_expired, _}, verify(sign_rs256(default_header(), Claims))).

exp_within_skew_is_accepted(_Config) ->
    Claims = (valid_claims())#{<<"exp">> => now_s() - 30},
    ?assertMatch({ok, _}, verify(sign_rs256(default_header(), Claims))).

exp_missing_is_invalid(_Config) ->
    Claims = maps:remove(<<"exp">>, valid_claims()),
    ?assertMatch({error, jwt_invalid, _}, verify(sign_rs256(default_header(), Claims))).

nbf_future_beyond_skew_is_expired(_Config) ->
    Claims = (valid_claims())#{<<"nbf">> => now_s() + 120},
    ?assertMatch({error, jwt_expired, _}, verify(sign_rs256(default_header(), Claims))).

nbf_within_skew_is_accepted(_Config) ->
    Claims = (valid_claims())#{<<"nbf">> => now_s() + 30},
    ?assertMatch({ok, _}, verify(sign_rs256(default_header(), Claims))).

iss_mismatch_is_invalid(_Config) ->
    Claims = (valid_claims())#{<<"iss">> => <<"https://other.example">>},
    ?assertMatch({error, jwt_invalid, _}, verify(sign_rs256(default_header(), Claims))).

aud_missing_is_invalid(_Config) ->
    Claims = maps:remove(<<"aud">>, valid_claims()),
    ?assertMatch({error, jwt_invalid, _}, verify(sign_rs256(default_header(), Claims))).

aud_mismatch_is_invalid(_Config) ->
    Claims = (valid_claims())#{<<"aud">> => <<"someone-else">>},
    ?assertMatch({error, jwt_invalid, _}, verify(sign_rs256(default_header(), Claims))).

aud_list_containing_is_accepted(_Config) ->
    Claims = (valid_claims())#{<<"aud">> => [<<"other">>, ?AUD]},
    ?assertMatch({ok, _}, verify(sign_rs256(default_header(), Claims))).

sub_missing_is_invalid(_Config) ->
    Claims = maps:remove(<<"sub">>, valid_claims()),
    ?assertMatch({error, jwt_invalid, _}, verify(sign_rs256(default_header(), Claims))).

sub_empty_is_invalid(_Config) ->
    Claims = (valid_claims())#{<<"sub">> => <<>>},
    ?assertMatch({error, jwt_invalid, _}, verify(sign_rs256(default_header(), Claims))).

tenant_missing_is_rejected(_Config) ->
    Claims = maps:remove(<<"tenant_id">>, valid_claims()),
    ?assertMatch({error, jwt_tenant_missing, _},
                 verify(sign_rs256(default_header(), Claims))).

tenant_empty_is_rejected(_Config) ->
    Claims = (valid_claims())#{<<"tenant_id">> => <<>>},
    ?assertMatch({error, jwt_tenant_missing, _},
                 verify(sign_rs256(default_header(), Claims))).

tenant_non_string_is_rejected(_Config) ->
    Claims = (valid_claims())#{<<"tenant_id">> => 42},
    ?assertMatch({error, jwt_tenant_missing, _},
                 verify(sign_rs256(default_header(), Claims))).

tenant_claim_is_configurable(_Config) ->
    Claims = maps:remove(<<"tenant_id">>, (valid_claims())#{<<"org">> => <<"acme">>}),
    Cfg = (cfg())#{tenant_claim => <<"org">>},
    ?assertMatch({ok, #{tenant_id := <<"acme">>}},
                 broker_security_jwt:verify(
                   sign_rs256(default_header(), Claims), [Cfg],
                   keyfun([rsa_jwk()]))).

issuer_cannot_widen_algorithms(_Config) ->
    %% The config narrows to RS256; an ES256 token from the same issuer is
    %% refused even though ES256 is globally supported.
    {Pub, Priv} = crypto:generate_key(ecdh, secp256r1),
    Token = sign_es256(valid_claims(), Priv),
    Cfg = (cfg())#{algorithms => [<<"RS256">>]},
    ?assertMatch({error, jwt_invalid, _},
                 broker_security_jwt:verify(Token, [Cfg], keyfun([es_jwk_pub(Pub)]))).

%%%_* Key selection -------------------------------------------------------

unknown_kid_is_reported(_Config) ->
    Header = (default_header())#{<<"kid">> => <<"missing">>},
    Token = sign_rs256(Header, valid_claims()),
    ?assertMatch({error, jwt_unknown_kid, _}, verify(Token)).

jwks_unavailable_is_propagated(_Config) ->
    Token = sign_rs256(default_header(), valid_claims()),
    KeyFun = fun(_Iss, _Kid, _Alg) -> {error, jwks_unavailable} end,
    ?assertMatch({error, jwks_unavailable, _},
                 broker_security_jwt:verify(Token, [cfg()], KeyFun)).

single_key_without_kid_is_accepted(_Config) ->
    Header = maps:remove(<<"kid">>, default_header()),
    Token = sign_rs256(Header, valid_claims()),
    ?assertMatch({ok, _},
                 broker_security_jwt:verify(Token, [cfg()], keyfun([rsa_jwk()]))).

multiple_keys_without_kid_is_rejected(_Config) ->
    %% Two eligible keys and no `kid': the verifier must not guess.
    Header = maps:remove(<<"kid">>, default_header()),
    Token = sign_rs256(Header, valid_claims()),
    Other = (rsa_jwk())#{<<"kid">> => <<"k2">>},
    ?assertMatch({error, jwt_invalid, _},
                 broker_security_jwt:verify(Token, [cfg()], keyfun([rsa_jwk(), Other]))).

kid_selects_among_keys(_Config) ->
    {Priv2, Jwk2} = new_rsa_jwk(<<"k2">>),
    Header = (default_header())#{<<"kid">> => <<"k2">>},
    Token = sign_rs256_with(Header, valid_claims(), Priv2),
    ?assertMatch({ok, #{kid := <<"k2">>}},
                 broker_security_jwt:verify(Token, [cfg()],
                                            keyfun([rsa_jwk(), Jwk2]))).

%%%_* Shape probe ---------------------------------------------------------

looks_like_jwt_accepts_compact_jws(_Config) ->
    ?assert(broker_security_jwt:looks_like_jwt(
              sign_rs256(default_header(), valid_claims()))),
    ?assert(broker_security_jwt:looks_like_jwt(
              <<(rfc_ed_input())/binary, ".c2ln">>)).

looks_like_jwt_rejects_opaque_tokens(_Config) ->
    ?assertNot(broker_security_jwt:looks_like_jwt(<<"opaque-static-token">>)),
    ?assertNot(broker_security_jwt:looks_like_jwt(<<"a.b">>)),
    ?assertNot(broker_security_jwt:looks_like_jwt(<<"a.b.c.d">>)),
    ?assertNot(broker_security_jwt:looks_like_jwt(<<"..">>)),
    ?assertNot(broker_security_jwt:looks_like_jwt(<<"not-base64!.x.y">>)),
    ?assertNot(broker_security_jwt:looks_like_jwt(42)).

%%%_* Helpers -------------------------------------------------------------

cfg() ->
    #{issuer => ?ISS,
      audience => ?AUD,
      tenant_claim => <<"tenant_id">>,
      algorithms => [<<"RS256">>, <<"ES256">>, <<"EdDSA">>],
      clock_skew_s => 60}.

default_header() ->
    #{<<"alg">> => <<"RS256">>, <<"kid">> => <<"k1">>}.

valid_claims() ->
    #{<<"iss">> => ?ISS,
      <<"aud">> => ?AUD,
      <<"sub">> => <<"alice">>,
      <<"tenant_id">> => <<"t1">>,
      <<"exp">> => now_s() + 3600}.

now_s() ->
    erlang:system_time(second).

verify(Token) ->
    broker_security_jwt:verify(Token, [cfg()], keyfun([rsa_jwk()])).

keyfun(Jwks) ->
    fun(_Issuer, Kid, Alg) ->
            {ok, broker_security_jwt:candidates(Jwks, Alg, Kid)}
    end.

%% Sign with the RFC 7515 A.2 private key (which we reconstruct from its JWK).
sign_rs256(Header, Claims) ->
    sign_rs256_with(Header, Claims, rsa_private_key()).

sign_rs256_with(Header, Claims, Priv) ->
    sign_with(Header, Claims, fun(Input) -> public_key:sign(Input, sha256, Priv) end).

sign_es256(Claims, Priv) ->
    Header = #{<<"alg">> => <<"ES256">>, <<"kid">> => <<"e1">>},
    sign_with(Header, Claims,
              fun(Input) ->
                      Der = crypto:sign(ecdsa, sha256, Input, [Priv, secp256r1]),
                      {'ECDSA-Sig-Value', R, S} =
                          public_key:der_decode('ECDSA-Sig-Value', Der),
                      <<R:256/big, S:256/big>>
              end).

sign_eddsa(Claims, Priv) ->
    Header = #{<<"alg">> => <<"EdDSA">>, <<"kid">> => <<"ed1">>},
    sign_with(Header, Claims,
              fun(Input) -> crypto:sign(eddsa, none, Input, [Priv, ed25519]) end).

sign_with(Header, Claims, SignFun) ->
    H64 = b64u(iolist_to_binary(json:encode(Header))),
    P64 = b64u(iolist_to_binary(json:encode(Claims))),
    Input = <<H64/binary, ".", P64/binary>>,
    Sig = SignFun(Input),
    <<Input/binary, ".", (b64u(Sig))/binary>>.

%% Header-only token: never reaches signature verification.
unsigned_token(Header, Claims) ->
    H64 = b64u(iolist_to_binary(json:encode(Header))),
    P64 = b64u(iolist_to_binary(json:encode(Claims))),
    <<H64/binary, ".", P64/binary, ".c2ln">>.

es_jwk_pub(<<4, X:32/binary, Y:32/binary>>) ->
    #{<<"kty">> => <<"EC">>, <<"crv">> => <<"P-256">>,
      <<"x">> => b64u(X), <<"y">> => b64u(Y),
      <<"kid">> => <<"e1">>, <<"use">> => <<"sig">>}.

es_public_key(XB64, YB64) ->
    X = b64u_decode(XB64),
    Y = b64u_decode(YB64),
    #{kty => 'EC',
      key => {{'ECPoint', <<4, X/binary, Y/binary>>},
              {namedCurve, {1, 2, 840, 10045, 3, 1, 7}}}}.

rsa_jwk() ->
    rsa_jwk(rsa_private_key()).

rsa_jwk(Priv) ->
    #'RSAPrivateKey'{modulus = N, publicExponent = E} = Priv,
    #{<<"kty">> => <<"RSA">>, <<"n">> => b64u(int_bin(N)),
      <<"e">> => b64u(int_bin(E)), <<"kid">> => <<"k1">>,
      <<"use">> => <<"sig">>, <<"alg">> => <<"RS256">>}.

new_rsa_jwk(Kid) ->
    Priv = generate_rsa(),
    Jwk = (rsa_jwk(Priv))#{<<"kid">> => Kid},
    {Priv, Jwk}.

generate_rsa() ->
    public_key:generate_key({rsa, 2048, 65537}).

int_bin(0) -> <<0>>;
int_bin(N) -> binary:encode_unsigned(N).

b64u(Bin) ->
    Enc = base64:encode(Bin),
    NoPad = binary:replace(Enc, <<"=">>, <<>>, [global]),
    binary:replace(binary:replace(NoPad, <<"+">>, <<"-">>, [global]),
                   <<"/">>, <<"_">>, [global]).

b64u_decode(Bin) ->
    Std0 = binary:replace(binary:replace(Bin, <<"-">>, <<"+">>, [global]),
                          <<"_">>, <<"/">>, [global]),
    Pad = case byte_size(Std0) rem 4 of
              0 -> <<>>;
              2 -> <<"==">>;
              3 -> <<"=">>
          end,
    base64:decode(<<Std0/binary, Pad/binary>>).

%%%_* RFC vectors ---------------------------------------------------------

%% RFC 7515 A.2: JWS Protected Header {"alg":"RS256"} and the shared payload.
rfc_rs_input() ->
    <<"eyJhbGciOiJSUzI1NiJ9.",
      "eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFt"
      "cGxlLmNvbS9pc19yb290Ijp0cnVlfQ">>.

rfc_rs_sig() ->
    b64u_decode(<<"cC4hiUPoj9Eetdgtv3hF80EGrhuB__dzERat0XF9g2VtQgr9PJbu3XOiZj5RZmh7"
                  "AAuHIm4Bh-0Qc_lF5YKt_O8W2Fp5jujGbds9uJdbF9CUAr7t1dnZcAcQjbKBYNX4"
                  "BAynRFdiuB--f_nZLgrnbyTyWzO75vRK5h6xBArLIARNPvkSjtQBMHlb1L07Qe7K"
                  "0GarZRmB_eSN9383LcOLn6_dO--xi12jzDwusC-eOkHWEsqtFZESc6BfI7noOPqv"
                  "hJ1phCnvWh6IeYI2w9QOYEUipUTI8np6LbgGY9Fs98rqVt5AXLIhWkWywlVmtVrB"
                  "p0igcN_IoypGlUPQGe77Rw">>).

%% RFC 7515 A.3.
rfc_es_input() ->
    <<"eyJhbGciOiJFUzI1NiJ9.",
      "eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFt"
      "cGxlLmNvbS9pc19yb290Ijp0cnVlfQ">>.

rfc_es_sig() ->
    b64u_decode(<<"DtEhU3ljbEg8L38VWAfUAqOyKAM6-Xx-F4GawxaepmXFCgfTjDxw5djxLa8ISlSA"
                  "pmWQxfKTUJqPP3-Kg6NU1Q">>).

rfc_es_x() -> <<"f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU">>.
rfc_es_y() -> <<"x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0">>.

%% RFC 8037 A.4.
rfc_ed_input() ->
    <<"eyJhbGciOiJFZERTQSJ9.RXhhbXBsZSBvZiBFZDI1NTE5IHNpZ25pbmc">>.

rfc_ed_sig() ->
    b64u_decode(<<"hgyY0il_MGCjP0JzlnLWG1PPOt7-09PGcvMg3AIbQR6dWbhijcNR4ki4iylGjg5BhVsPt"
                  "9g7sVvpAr_MuM0KAg">>).

rfc_ed_x() -> <<"11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo">>.

%% RFC 7515 A.2 RSA key (n, e for the public key; full CRT for signing).
rsa_public_key() ->
    #'RSAPublicKey'{modulus = rsa_n(), publicExponent = rsa_e()}.

rsa_verify_key() ->
    #{kty => 'RSA', key => rsa_public_key()}.

rsa_private_key() ->
    #'RSAPrivateKey'{version = 'two-prime',
                     modulus = rsa_n(),
                     publicExponent = rsa_e(),
                     privateExponent = rsa_d(),
                     prime1 = rsa_p(),
                     prime2 = rsa_q(),
                     exponent1 = rsa_dp(),
                     exponent2 = rsa_dq(),
                     coefficient = rsa_qi(),
                     otherPrimeInfos = asn1_NOVALUE}.

rsa_n() ->
    b64u_int(<<"ofgWCuLjybRlzo0tZWJjNiuSfb4p4fAkd_wWJcyQoTbji9k0l8W26mPddx"
               "HmfHQp-Vaw-4qPCJrcS2mJPMEzP1Pt0Bm4d4QlL-yRT-SFd2lZS-pCgNMs"
               "D1W_YpRPEwOWvG6b32690r2jZ47soMZo9wGzjb_7OMg0LOL-bSf63kpaSH"
               "SXndS5z5rexMdbBYUsLA9e-KXBdQOS-UTo7WTBEMa2R2CapHg665xsmtdV"
               "MTBQY4uDZlxvb3qCo5ZwKh9kG4LT6_I5IhlJH7aGhyxXFvUK-DWNmoudF8"
               "NAco9_h9iaGNj8q2ethFkMLs91kzk2PAcDTW9gb54h4FRWyuXpoQ">>).

rsa_e() -> b64u_int(<<"AQAB">>).

rsa_d() ->
    b64u_int(<<"Eq5xpGnNCivDflJsRQBXHx1hdR1k6Ulwe2JZD50LpXyWPEAeP88vLNO97I"
               "jlA7_GQ5sLKMgvfTeXZx9SE-7YwVol2NXOoAJe46sui395IW_GO-pWJ1O0"
               "BkTGoVEn2bKVRUCgu-GjBVaYLU6f3l9kJfFNS3E0QbVdxzubSu3Mkqzjkn"
               "439X0M_V51gfpRLI9JYanrC4D4qAdGcopV_0ZHHzQlBjudU2QvXt4ehNYT"
               "CBr6XCLQUShb1juUO1ZdiYoFaFQT5Tw8bGUl_x_jTj3ccPDVZFD9pIuhLh"
               "BOneufuBiB4cS98l2SR_RQyGWSeWjnczT0QU91p1DhOVRuOopznQ">>).

rsa_p() ->
    b64u_int(<<"4BzEEOtIpmVdVEZNCqS7baC4crd0pqnRH_5IB3jw3bcxGn6QLvnEtfdUdi"
               "YrqBdss1l58BQ3KhooKeQTa9AB0Hw_Py5PJdTJNPY8cQn7ouZ2KKDcmnPG"
               "BY5t7yLc1QlQ5xHdwW1VhvKn-nXqhJTBgIPgtldC-KDV5z-y2XDwGUc">>).

rsa_q() ->
    b64u_int(<<"uQPEfgmVtjL0Uyyx88GZFF1fOunH3-7cepKmtH4pxhtCoHqpWmT8YAmZxa"
               "ewHgHAjLYsp1ZSe7zFYHj7C6ul7TjeLQeZD_YwD66t62wDmpe_HlB-TnBA"
               "-njbglfIsRLtXlnDzQkv5dTltRJ11BKBBypeeF6689rjcJIDEz9RWdc">>).

rsa_dp() ->
    b64u_int(<<"BwKfV3Akq5_MFZDFZCnW-wzl-CCo83WoZvnLQwCTeDv8uzluRSnm71I3Q"
               "CLdhrqE2e9YkxvuxdBfpT_PI7Yz-FOKnu1R6HsJeDCjn12Sk3vmAktV2zb"
               "34MCdy7cpdTh_YVr7tss2u6vneTwrA86rZtu5Mbr1C1XsmvkxHQAdYo0">>).

rsa_dq() ->
    b64u_int(<<"h_96-mK1R_7glhsum81dZxjTnYynPbZpHziZjeeHcXYsXaaMwkOlODsWa"
               "7I9xXDoRwbKgB719rrmI2oKr6N3Do9U0ajaHF-NKJnwgjMd2w9cjz3_-ky"
               "NlxAr2v4IKhGNpmM5iIgOS1VZnOZ68m6_pbLBSp3nssTdlqvd0tIiTHU">>).

rsa_qi() ->
    b64u_int(<<"IYd7DHOhrWvxkwPQsRM2tOgrjbcrfvtQJipd-DlcxyVuuM9sQLdgjVk2o"
               "y26F0EmpScGLq2MowX7fhd_QJQ3ydy5cY7YIBi87w93IKLEdfnbJtoOPLU"
               "W0ITrJReOgo1cq9SbsxYawBgfp_gh6A5603k2-ZQwVK0JKSHuLFkuQ3U">>).

b64u_int(B64) ->
    binary:decode_unsigned(b64u_decode(B64)).
