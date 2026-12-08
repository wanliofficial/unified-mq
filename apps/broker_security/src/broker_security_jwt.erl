%% @doc JWT (JWS compact serialization) verification for the unified bearer
%% credential path (ADR-049).
%%
%% This module is **pure**: parsing, header checks, claim validation and
%% signature verification only. Keys are supplied by the caller through a
%% `KeyFun', so nothing here touches the network and every rule can be pinned
%% against the official RFC vectors in the suite.
%%
%% Design rules from ADR-049 that live here:
%%
%%   * algorithm allowlist `RS256' / `ES256' / `EdDSA' only -- `none' and
%%     `HS*' are not representable;
%%   * key-source header fields (`jku', `jwk', `x5u', `x5c') are ignored: keys
%%     come from the configured JWKS, never from the token;
%%   * `crit' must be absent/empty and `b64' must be absent/true (RFC 7797 is
%%     not implemented);
%%   * `iss' selects the issuer config, `aud' and `exp' are mandatory, `sub' is
%%     the principal and the tenant must come from a configurable claim.
%%
%% The three reasons a caller may surface are deliberately coarse; the caller
%% maps all of them onto the same client-facing `bad_username_or_password'.
-module(broker_security_jwt).

-export([looks_like_jwt/1,
         verify/3,
         validate_claims/3,
         verify_signature/4,
         candidates/3,
         decode_segment/1]).

-include_lib("public_key/include/public_key.hrl").

-define(SUPPORTED_ALGS, [<<"RS256">>, <<"ES256">>, <<"EdDSA">>]).

-type reason() :: jwt_invalid
                | jwt_expired
                | jwt_unknown_kid
                | jwks_unavailable
                | jwt_tenant_missing.
-type keyfun() :: fun((binary(), binary() | undefined, binary()) ->
                             {ok, [map()]} | {error, term()}).

-export_type([reason/0, keyfun/0]).

%%%_* API -----------------------------------------------------------------

%% @doc Cheap shape probe: exactly two dots, three non-empty base64url
%% segments, and a header that decodes to a JSON object carrying a binary
%% `alg'. Runs before any config or network access, so a static opaque token is
%% never mistaken for a JWT merely because it contains dots.
-spec looks_like_jwt(term()) -> boolean().
looks_like_jwt(Token) when is_binary(Token) ->
    case split_token(Token) of
        {ok, H64, _P64, _S64} ->
            case decode_json_segment(H64) of
                {ok, #{<<"alg">> := Alg}} when is_binary(Alg) -> true;
                _ -> false
            end;
        error ->
            false
    end;
looks_like_jwt(_Other) ->
    false.

%% @doc Full verification: header, issuer selection, signature, claims.
%%
%% `IssuerCfgs' is the configured issuer list; the token's (still unverified)
%% `iss' picks one, and only then are its keys consulted. A token that names an
%% issuer we do not know is rejected without a network call.
-spec verify(binary(), [map()], keyfun()) ->
          {ok, map()} | {error, reason(), map()}.
verify(Token, IssuerCfgs, KeyFun) ->
    Now = erlang:system_time(second),
    case split_token(Token) of
        {ok, H64, P64, S64} ->
            verify_parts(H64, P64, S64, IssuerCfgs, KeyFun, Now);
        error ->
            {error, jwt_invalid, #{}}
    end.

%% @doc Claim validation against one issuer config. Exposed separately so the
%% boundary cases (`exp' + skew, `nbf', `aud' as a list, missing tenant) can be
%% exercised without minting signatures.
-spec validate_claims(map(), map(), integer()) ->
          {ok, #{principal := binary(), tenant_id := binary()}} | {error, reason()}.
validate_claims(Claims, Cfg, Now) when is_map(Claims), is_map(Cfg) ->
    Skew = maps:get(clock_skew_s, Cfg, 60),
    TenantClaim = maps:get(tenant_claim, Cfg, <<"tenant_id">>),
    case check_time(Claims, Now, Skew) of
        ok ->
            case check_iss_aud(Claims, Cfg) of
                ok ->
                    case check_sub(Claims) of
                        {ok, Sub} ->
                            case check_tenant(Claims, TenantClaim) of
                                {ok, Tenant} ->
                                    {ok, #{principal => Sub, tenant_id => Tenant}};
                                {error, Reason} ->
                                    {error, Reason}
                            end;
                        {error, Reason} ->
                            {error, Reason}
                    end;
                {error, Reason} ->
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

%% @doc Verify one detached signature. `Key' is the internal shape produced by
%% `candidates/3' (`#{kty := rsa | ec | okp, key := term()}'). Never raises: a
%% malformed signature or key is simply `false'.
-spec verify_signature(binary(), iodata(), binary(), map()) -> boolean().
verify_signature(<<"RS256">>, Input, Sig, #{kty := 'RSA', key := Key}) ->
    safe_verify(fun() -> public_key:verify(Input, sha256, Sig, Key) end);
verify_signature(<<"ES256">>, Input, Sig, #{kty := 'EC', key := Key}) ->
    %% JWS carries ECDSA as raw R||S; public_key wants the ASN.1 wrapper.
    case es_signature_der(Sig) of
        {ok, Der} ->
            safe_verify(fun() -> public_key:verify(Input, sha256, Der, Key) end);
        error ->
            false
    end;
verify_signature(<<"EdDSA">>, Input, Sig, #{kty := 'OKP', key := Pub}) ->
    safe_verify(fun() -> crypto:verify(eddsa, none, Input, Sig, [Pub, ed25519]) end);
verify_signature(_Alg, _Input, _Sig, _Key) ->
    false.

%% @doc Filter a JWKS key list down to the keys usable for `Alg' (and `Kid'
%% when given). Eligibility follows ADR-049 D3: `kty'/`crv' must match the
%% algorithm, `use' must be absent or `sig', `key_ops' must be absent or
%% contain `verify', and a per-key `alg' must be absent or equal.
-spec candidates(term(), binary(), binary() | undefined) -> [map()].
candidates(Jwks, Alg, Kid) when is_list(Jwks) ->
    lists:filtermap(fun(Jwk) -> candidate(Jwk, Alg, Kid) end, Jwks);
candidates(_Jwks, _Alg, _Kid) ->
    [].

%% @doc base64url-decode without padding (RFC 7515 §2). Rejects `=', `+', `/'
%% and whitespace so a padded/standard-base64 segment cannot slip through.
-spec decode_segment(binary()) -> {ok, binary()} | error.
decode_segment(Seg) when is_binary(Seg) ->
    case valid_b64url(Seg) of
        true ->
            try {ok, base64:decode(pad(Seg))}
            catch _:_ -> error
            end;
        false ->
            error
    end;
decode_segment(_Other) ->
    error.

%%%_* Token parsing --------------------------------------------------------

split_token(Token) ->
    case binary:split(Token, <<".">>, [global]) of
        [H, P, S] when H =/= <<>>, P =/= <<>>, S =/= <<>> -> {ok, H, P, S};
        _ -> error
    end.

verify_parts(H64, P64, S64, IssuerCfgs, KeyFun, Now) ->
    case decode_json_segment(H64) of
        {ok, Header} ->
            case decode_json_segment(P64) of
                {ok, Claims} ->
                    verify_decoded(H64, P64, S64, Header, Claims,
                                   IssuerCfgs, KeyFun, Now);
                error ->
                    {error, jwt_invalid, header_meta(Header)}
            end;
        error ->
            {error, jwt_invalid, #{}}
    end.

verify_decoded(H64, P64, S64, Header, Claims, IssuerCfgs, KeyFun, Now) ->
    Meta0 = header_meta(Header),
    case header_check(Header) of
        {ok, Alg} ->
            case find_issuer(Claims, IssuerCfgs) of
                {ok, Cfg} ->
                    Issuer = maps:get(issuer, Cfg),
                    Meta = Meta0#{issuer => Issuer},
                    case alg_allowed(Alg, Cfg) of
                        false ->
                            {error, jwt_invalid, Meta};
                        true ->
                            verify_signature_and_claims(
                              H64, P64, S64, Header, Claims, Alg, Cfg,
                              Issuer, Meta, KeyFun, Now)
                    end;
                error ->
                    {error, jwt_invalid, Meta0}
            end;
        {error, Reason} ->
            {error, Reason, Meta0}
    end.

verify_signature_and_claims(H64, P64, S64, Header, Claims, Alg, Cfg,
                            Issuer, Meta, KeyFun, Now) ->
    Kid = maps:get(<<"kid">>, Header, undefined),
    case KeyFun(Issuer, Kid, Alg) of
        {ok, Keys} when is_list(Keys) ->
            Input = <<H64/binary, ".", P64/binary>>,
            case check_signature(Input, S64, Alg, Kid, Keys) of
                ok ->
                    case validate_claims(Claims, Cfg, Now) of
                        {ok, Id} ->
                            {ok, Id#{issuer => Issuer, kid => Kid, alg => Alg}};
                        {error, Reason} ->
                            {error, Reason, Meta}
                    end;
                {error, Reason} ->
                    {error, Reason, Meta}
            end;
        {error, Reason} ->
            {error, normalize_key_error(Reason), Meta}
    end.

%%%_* Header rules ---------------------------------------------------------

header_check(Header) ->
    case maps:get(<<"alg">>, Header, undefined) of
        Alg when is_binary(Alg) ->
            case lists:member(Alg, ?SUPPORTED_ALGS)
                 andalso b64_ok(Header)
                 andalso crit_ok(Header) of
                true -> {ok, Alg};
                false -> {error, jwt_invalid}
            end;
        _ ->
            {error, jwt_invalid}
    end.

b64_ok(Header) ->
    maps:get(<<"b64">>, Header, true) =:= true.

crit_ok(Header) ->
    case maps:get(<<"crit">>, Header, undefined) of
        undefined -> true;
        [] -> true;
        _ -> false
    end.

alg_allowed(Alg, Cfg) ->
    Allowed = maps:get(algorithms, Cfg, ?SUPPORTED_ALGS),
    is_list(Allowed)
        andalso lists:member(Alg, Allowed)
        andalso lists:member(Alg, ?SUPPORTED_ALGS).

find_issuer(Claims, IssuerCfgs) when is_list(IssuerCfgs) ->
    case maps:get(<<"iss">>, Claims, undefined) of
        Iss when is_binary(Iss) ->
            case [C || C <- IssuerCfgs, is_map(C),
                       maps:get(issuer, C, undefined) =:= Iss] of
                [Cfg | _] -> {ok, Cfg};
                [] -> error
            end;
        _ ->
            error
    end;
find_issuer(_Claims, _IssuerCfgs) ->
    error.

%%%_* Claim rules ----------------------------------------------------------

check_time(Claims, Now, Skew) ->
    case number(maps:get(<<"exp">>, Claims, undefined)) of
        {ok, Exp} ->
            case Now < Exp + Skew of
                false ->
                    {error, jwt_expired};
                true ->
                    check_nbf(maps:get(<<"nbf">>, Claims, undefined), Now, Skew)
            end;
        error ->
            {error, jwt_invalid}
    end.

check_nbf(undefined, _Now, _Skew) ->
    ok;
check_nbf(Nbf, Now, Skew) ->
    case number(Nbf) of
        {ok, N} when Now + Skew >= N -> ok;
        {ok, _N} -> {error, jwt_expired};
        error -> {error, jwt_invalid}
    end.

check_iss_aud(Claims, Cfg) ->
    Iss = maps:get(issuer, Cfg, undefined),
    Aud = maps:get(audience, Cfg, undefined),
    case maps:get(<<"iss">>, Claims, undefined) =:= Iss
         andalso aud_matches(maps:get(<<"aud">>, Claims, undefined), Aud) of
        true -> ok;
        false -> {error, jwt_invalid}
    end.

aud_matches(Aud, Aud) when is_binary(Aud), Aud =/= <<>> ->
    true;
aud_matches(Claim, Aud) when is_list(Claim) ->
    lists:member(Aud, Claim);
aud_matches(_Claim, _Aud) ->
    false.

check_sub(Claims) ->
    case maps:get(<<"sub">>, Claims, undefined) of
        Sub when is_binary(Sub), Sub =/= <<>> -> {ok, Sub};
        _ -> {error, jwt_invalid}
    end.

check_tenant(Claims, ClaimName) ->
    case maps:get(ClaimName, Claims, undefined) of
        Tenant when is_binary(Tenant), Tenant =/= <<>> -> {ok, Tenant};
        _ -> {error, jwt_tenant_missing}
    end.

number(V) when is_integer(V) -> {ok, V};
number(V) when is_float(V) -> {ok, V};
number(_) -> error.

%%%_* Signature selection --------------------------------------------------

check_signature(Input, S64, Alg, Kid, Keys) ->
    Candidates =
        case {Kid, Keys} of
            {undefined, [Key]} -> [Key];
            {undefined, _} -> [];
            {_Kid, _} -> Keys
        end,
    case Candidates of
        [] when Kid =:= undefined ->
            %% No kid and not exactly one usable key: ambiguous, do not guess.
            {error, jwt_invalid};
        [] ->
            {error, jwt_unknown_kid};
        _ ->
            case decode_segment(S64) of
                {ok, Sig} ->
                    case lists:any(fun(Key) -> verify_signature(Alg, Input, Sig, Key) end,
                                   Candidates) of
                        true -> ok;
                        false -> {error, jwt_invalid}
                    end;
                error ->
                    {error, jwt_invalid}
            end
    end.

%% JWS carries ECDSA signatures as raw R||S (RFC 7515 §A.3); `public_key'
%% wants the ASN.1 `ECDSA-Sig-Value' wrapper.
es_signature_der(<<R:256/big, S:256/big>>) ->
    try {ok, public_key:der_encode('ECDSA-Sig-Value', {'ECDSA-Sig-Value', R, S})}
    catch _:_ -> error
    end;
es_signature_der(_Sig) ->
    error.

normalize_key_error(jwt_unknown_kid) -> jwt_unknown_kid;
normalize_key_error(jwks_unavailable) -> jwks_unavailable;
normalize_key_error(_) -> jwks_unavailable.

header_meta(Header) ->
    M0 = case maps:get(<<"alg">>, Header, undefined) of
             Alg when is_binary(Alg) -> #{alg => Alg};
             _ -> #{}
         end,
    case maps:get(<<"kid">>, Header, undefined) of
        Kid when is_binary(Kid) -> M0#{kid => Kid};
        _ -> M0
    end.

%%%_* JWK -> key -----------------------------------------------------------

candidate(Jwk, Alg, Kid) when is_map(Jwk) ->
    case eligible(Jwk, Alg, Kid) of
        true ->
            case public_key_of(Jwk) of
                {ok, Kty, Key} -> {true, #{kty => Kty, key => Key}};
                error -> false
            end;
        false ->
            false
    end;
candidate(_Jwk, _Alg, _Kid) ->
    false.

eligible(Jwk, Alg, Kid) ->
    kty_matches(Alg, maps:get(<<"kty">>, Jwk, undefined))
        andalso kid_ok(Jwk, Kid)
        andalso use_ok(maps:get(<<"use">>, Jwk, undefined))
        andalso key_ops_ok(maps:get(<<"key_ops">>, Jwk, undefined))
        andalso alg_field_ok(maps:get(<<"alg">>, Jwk, undefined), Alg)
        andalso crv_ok(Alg, maps:get(<<"crv">>, Jwk, undefined)).

kty_matches(<<"RS256">>, <<"RSA">>) -> true;
kty_matches(<<"ES256">>, <<"EC">>) -> true;
kty_matches(<<"EdDSA">>, <<"OKP">>) -> true;
kty_matches(_Alg, _Kty) -> false.

kid_ok(_Jwk, undefined) -> true;
kid_ok(Jwk, Kid) -> maps:get(<<"kid">>, Jwk, undefined) =:= Kid.

use_ok(undefined) -> true;
use_ok(<<"sig">>) -> true;
use_ok(_) -> false.

key_ops_ok(undefined) -> true;
key_ops_ok(Ops) when is_list(Ops) -> lists:member(<<"verify">>, Ops);
key_ops_ok(_) -> false.

alg_field_ok(undefined, _Alg) -> true;
alg_field_ok(Alg, Alg) -> true;
alg_field_ok(_Field, _Alg) -> false.

crv_ok(<<"ES256">>, Crv) -> Crv =:= <<"P-256">>;
crv_ok(<<"EdDSA">>, Crv) -> Crv =:= <<"Ed25519">>;
crv_ok(_Alg, _Crv) -> true.

public_key_of(#{<<"kty">> := <<"RSA">>} = Jwk) ->
    case {decode_segment(maps:get(<<"n">>, Jwk, <<>>)),
          decode_segment(maps:get(<<"e">>, Jwk, <<>>))} of
        {{ok, NBin}, {ok, EBin}} when byte_size(NBin) > 0, byte_size(EBin) > 0 ->
            {ok, 'RSA', #'RSAPublicKey'{
                           modulus = binary:decode_unsigned(NBin),
                           publicExponent = binary:decode_unsigned(EBin)}};
        _ ->
            error
    end;
public_key_of(#{<<"kty">> := <<"EC">>} = Jwk) ->
    case {decode_segment(maps:get(<<"x">>, Jwk, <<>>)),
          decode_segment(maps:get(<<"y">>, Jwk, <<>>))} of
        {{ok, X}, {ok, Y}} when byte_size(X) =:= 32, byte_size(Y) =:= 32 ->
            %% Uncompressed point 0x04 || X || Y on P-256 (secp256r1).
            Point = <<4, X/binary, Y/binary>>,
            {ok, 'EC', {{'ECPoint', Point},
                        {namedCurve, {1, 2, 840, 10045, 3, 1, 7}}}};
        _ ->
            error
    end;
public_key_of(#{<<"kty">> := <<"OKP">>} = Jwk) ->
    case decode_segment(maps:get(<<"x">>, Jwk, <<>>)) of
        {ok, X} when byte_size(X) =:= 32 ->
            {ok, 'OKP', X};
        _ ->
            error
    end;
public_key_of(_Jwk) ->
    error.

%%%_* base64url ------------------------------------------------------------

valid_b64url(<<>>) ->
    false;
valid_b64url(Bin) ->
    byte_size(Bin) rem 4 =/= 1 andalso valid_b64url_chars(Bin).

valid_b64url_chars(<<>>) ->
    true;
valid_b64url_chars(<<C, Rest/binary>>) when C >= $A, C =< $Z -> valid_b64url_chars(Rest);
valid_b64url_chars(<<C, Rest/binary>>) when C >= $a, C =< $z -> valid_b64url_chars(Rest);
valid_b64url_chars(<<C, Rest/binary>>) when C >= $0, C =< $9 -> valid_b64url_chars(Rest);
valid_b64url_chars(<<C, Rest/binary>>) when C =:= $-; C =:= $_ -> valid_b64url_chars(Rest);
valid_b64url_chars(_) -> false.

pad(Bin) ->
    Std = binary:replace(binary:replace(Bin, <<"-">>, <<"+">>, [global]),
                         <<"_">>, <<"/">>, [global]),
    case byte_size(Std) rem 4 of
        0 -> Std;
        2 -> <<Std/binary, "==">>;
        3 -> <<Std/binary, "=">>
    end.

decode_json_segment(Seg) ->
    case decode_segment(Seg) of
        {ok, Bin} ->
            try json:decode(Bin) of
                Map when is_map(Map) -> {ok, Map};
                _ -> error
            catch
                _:_ -> error
            end;
        error ->
            error
    end.

safe_verify(Fun) ->
    try Fun() of
        true -> true;
        _ -> false
    catch
        _:_ -> false
    end.
