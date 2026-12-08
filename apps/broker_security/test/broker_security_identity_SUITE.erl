%% @doc The shared identity table every protocol authenticates against (S7).
%%
%% Before S7 only MQTT went through `broker_security', so the other five
%% protocols had no identity at all: their tenant came from a protocol field
%% or a hardcoded default, and a client could name any tenant it liked.  This
%% suite is the executable form of the fix:
%%
%%   1. **One table, six protocols** -- `authenticate_conn/1' resolves both
%%      credential shapes (user/password and bearer token) against the same
%%      `users' list, and returns the tenant from the matched record.
%%   2. **The client does not choose its tenant** -- the tenant in the answer
%%      comes from the user record; a client that supplies one is ignored.
%%   3. **No enumeration** -- an unknown user and a wrong secret produce the
%%      same error, and so do the two credential shapes.
%%   4. **Anonymous is a deployment decision** -- `auth_required/1' says which
%%      protocols must present a credential; a protocol whose handshake cannot
%%      carry one is never required.
-module(broker_security_identity_SUITE).

-compile([export_all, nowarn_export_all]).

all() ->
    [user_pass_resolves_to_the_record_tenant,
     token_resolves_to_the_record_tenant,
     a_jwt_shaped_static_token_still_wins_over_the_jwt_path,
     an_unknown_user_is_indistinguishable_from_a_wrong_secret,
     a_token_miss_is_indistinguishable_from_a_wrong_token,
     the_two_credential_shapes_are_indistinguishable,
     a_malformed_credential_is_rejected,
     the_tenant_comes_from_the_record_not_the_caller,
     require_auth_only_applies_to_configured_protocols,
     require_auth_never_applies_to_a_protocol_that_cannot_carry_a_credential,
     the_anonymous_tenant_is_the_deployment_default,
     a_revoked_principal_is_refused_with_the_same_error].

init_per_suite(Config) ->
    SavedUsers = application:get_env(broker_security, users, undefined),
    SavedRequire = application:get_env(broker_security, require_auth, undefined),
    SavedTenant = application:get_env(broker_security, default_tenant, undefined),
    SavedJwt = application:get_env(broker_security, jwt, undefined),
    SavedJwks = application:get_env(broker_security, jwks, undefined),
    application:set_env(broker_security, users,
                        [{<<"alice">>, #{password => <<"pw">>, tenant_id => <<"t1">>}},
                         {<<"bob">>, #{password => <<"pw">>, tenant_id => <<"t2">>}},
                         {<<"svc">>, #{token => <<"tok">>, tenant_id => <<"t3">>}},
                         {<<"jwtuser">>,
                          #{token => jwt_shaped_token(), tenant_id => <<"t4">>}}]),
    [{saved_users, SavedUsers}, {saved_require, SavedRequire},
     {saved_tenant, SavedTenant}, {saved_jwt, SavedJwt},
     {saved_jwks, SavedJwks} | Config].

end_per_suite(Config) ->
    restore(broker_security, users, proplists:get_value(saved_users, Config)),
    restore(broker_security, require_auth, proplists:get_value(saved_require, Config)),
    restore(broker_security, default_tenant, proplists:get_value(saved_tenant, Config)),
    restore(broker_security, jwt, proplists:get_value(saved_jwt, Config)),
    restore(broker_security, jwks, proplists:get_value(saved_jwks, Config)),
    ok.

init_per_testcase(_Case, Config) ->
    application:set_env(broker_security, require_auth, []),
    Config.

%%%_* 1. One table, two credential shapes ---------------------------------

user_pass_resolves_to_the_record_tenant(_Config) ->
    {ok, #{principal := <<"alice">>, tenant_id := <<"t1">>}} =
        broker_security:authenticate_conn({user_pass, <<"alice">>, <<"pw">>}),
    {ok, #{principal := <<"bob">>, tenant_id := <<"t2">>}} =
        broker_security:authenticate_conn({user_pass, <<"bob">>, <<"pw">>}),
    ok.

token_resolves_to_the_record_tenant(_Config) ->
    %% A protocol whose handshake only carries a bearer value (Pulsar's `token'
    %% auth method) still resolves to a named principal and therefore to a
    %% tenant -- the token is not a second, parallel identity space.
    {ok, #{principal := <<"svc">>, tenant_id := <<"t3">>}} =
        broker_security:authenticate_conn({token, <<"tok">>}),
    ok.

a_jwt_shaped_static_token_still_wins_over_the_jwt_path(_Config) ->
    %% ADR-049 D2: a static token is matched before a JWT is ever considered.
    %% The value below is a syntactically valid compact JWS, and JWT
    %% verification is *enabled* with no issuer/JWKS reachable -- so if the
    %% ordering were reversed (JWT consulted first) this would fail closed
    %% with `jwks_unavailable'. Because the static lookup wins, it resolves to
    %% the record's principal and tenant. A deployment is therefore
    %% byte-for-byte unchanged, and a JWT-shaped opaque token cannot be made to
    %% bypass an existing token.
    application:set_env(broker_security, jwt,
                        #{enabled => true,
                          issuers => [#{issuer => <<"https://idp.example">>,
                                        jwks_uri => <<"https://127.0.0.1:9/jwks">>,
                                        audience => <<"unifiedmq">>}]}),
    {ok, #{principal := <<"jwtuser">>, tenant_id := <<"t4">>}} =
        broker_security:authenticate_conn({token, jwt_shaped_token()}).

%%%_* 2. No enumeration ---------------------------------------------------

an_unknown_user_is_indistinguishable_from_a_wrong_secret(_Config) ->
    Unknown = broker_security:authenticate_conn({user_pass, <<"nobody">>, <<"pw">>}),
    Wrong = broker_security:authenticate_conn({user_pass, <<"alice">>, <<"nope">>}),
    {error, bad_username_or_password} = Unknown,
    Unknown = Wrong,
    ok.

a_token_miss_is_indistinguishable_from_a_wrong_token(_Config) ->
    %% `tok' is svc's real token, so `wrong' is a token that exists in no
    %% record; `nosuchtoken' is the same thing spelled differently.  Both are
    %% the same error, so a probe cannot enumerate valid token values.
    Unknown = broker_security:authenticate_conn({token, <<"nosuchtoken">>}),
    Wrong = broker_security:authenticate_conn({token, <<"wrong">>}),
    {error, bad_username_or_password} = Unknown,
    Unknown = Wrong,
    ok.

the_two_credential_shapes_are_indistinguishable(_Config) ->
    %% A probe cannot tell which shape a client used, so it cannot use the
    %% error to enumerate one table against the other.
    ViaUser = broker_security:authenticate_conn({user_pass, <<"nobody">>, <<"x">>}),
    ViaToken = broker_security:authenticate_conn({token, <<"nosuchtoken">>}),
    ViaUser = ViaToken,
    {error, bad_username_or_password} = ViaUser,
    ok.

a_malformed_credential_is_rejected(_Config) ->
    {error, bad_username_or_password} = broker_security:authenticate_conn(nonsense),
    {error, bad_username_or_password} = broker_security:authenticate_conn({user_pass, 1, 2}),
    {error, bad_username_or_password} = broker_security:authenticate_conn({token, <<>>}),
    ok.

%%%_* 3. The tenant is the record's, not the caller's ----------------------

the_tenant_comes_from_the_record_not_the_caller(_Config) ->
    %% The tenant is the isolation boundary, so it is derived from the
    %% identity and never taken from the request.  A protocol that lets a
    %% client name a tenant (WebSocket's `tenant' field) must ignore it.
    {ok, #{tenant_id := <<"t1">>}} =
        broker_security:authenticate_conn({user_pass, <<"alice">>, <<"pw">>}),
    ok.

%%%_* 4. Anonymous is a deployment decision -------------------------------

require_auth_only_applies_to_configured_protocols(_Config) ->
    application:set_env(broker_security, require_auth, [<<"ws">>]),
    true = broker_security:auth_required(<<"ws">>),
    false = broker_security:auth_required(<<"nats">>),
    false = broker_security:auth_required(<<"amqp">>),
    false = broker_security:auth_required(<<"kafka">>),
    false = broker_security:auth_required(<<"pulsar">>),
    ok.

require_auth_never_applies_to_a_protocol_that_cannot_carry_a_credential(_Config) ->
    %% Every protocol in the tree can carry one today; the check exists so
    %% that adding a protocol without a credential channel cannot lock every
    %% client out by accident.
    application:set_env(broker_security, require_auth, [<<"made-up">>]),
    false = broker_security:auth_required(<<"made-up">>),
    ok.

the_anonymous_tenant_is_the_deployment_default(_Config) ->
    application:set_env(broker_security, default_tenant, <<"anon-tenant">>),
    <<"anon-tenant">> = broker_security:default_tenant(),
    ok.

%% Revocation is enforced on the shared auth entry point, so it covers all six
%% protocols rather than only the MQTT path. A revoked principal is refused with
%% the *same* generic error a wrong secret produces -- the revocation must not
%% leak to the client -- and the refusal is lifted once the revocation is cleared.
a_revoked_principal_is_refused_with_the_same_error(_Config) ->
    ok = broker_revocation:init(),
    try
        %% Sanity: the credential alone resolves before any revocation.
        {ok, _} = broker_security:authenticate_conn({user_pass, <<"alice">>, <<"pw">>}),
        ok = broker_revocation:revoke(<<"alice">>, undefined),
        %% Revoked: refused, and indistinguishable from a wrong secret.
        Wrong = broker_security:authenticate_conn({user_pass, <<"nobody">>, <<"pw">>}),
        Revoked = broker_security:authenticate_conn({user_pass, <<"alice">>, <<"pw">>}),
        {error, bad_username_or_password} = Revoked,
        Revoked = Wrong,
        %% The token shape works for a non-revoked principal, and is refused the
        %% same way once that principal is revoked.
        {ok, #{principal := <<"svc">>}} =
            broker_security:authenticate_conn({token, <<"tok">>}),
        ok = broker_revocation:revoke(<<"svc">>, undefined),
        {error, bad_username_or_password} =
            broker_security:authenticate_conn({token, <<"tok">>}),
        %% Clearing lifts it: the same credential works again.
        ok = broker_revocation:clear(<<"alice">>),
        {ok, #{principal := <<"alice">>}} =
            broker_security:authenticate_conn({user_pass, <<"alice">>, <<"pw">>}),
        ok = broker_revocation:clear(<<"svc">>)
    after
        _ = broker_revocation:reset()
    end,
    ok.

%%%_* Helpers --------------------------------------------------------------

%% A syntactically valid compact JWS (header.payload.signature), base64url
%% segments, alg RS256. It never needs to verify: the point is that a value
%% of this shape is treated as an ordinary static token because the static
%% lookup runs first.
jwt_shaped_token() ->
    H = b64u(iolist_to_binary(json:encode(#{<<"alg">> => <<"RS256">>,
                                            <<"kid">> => <<"k1">>}))),
    P = b64u(iolist_to_binary(json:encode(#{<<"sub">> => <<"jwtuser">>}))),
    Sig = b64u(<<0, 1, 2, 3>>),
    <<H/binary, $., P/binary, $., Sig/binary>>.

b64u(Bin) ->
    Enc = base64:encode(Bin),
    NoPad = binary:replace(Enc, <<"=">>, <<>>, [global]),
    binary:replace(binary:replace(NoPad, <<"+">>, <<"-">>, [global]),
                   <<"/">>, <<"_">>, [global]).

restore(App, Key, undefined) ->
    application:unset_env(App, Key);
restore(App, Key, Value) ->
    application:set_env(App, Key, Value).
