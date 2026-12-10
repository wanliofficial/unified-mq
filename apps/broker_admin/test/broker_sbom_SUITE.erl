%% @doc Gap #8: the CycloneDX SBOM.
%%
%% Two layers are pinned here. The pure builder (`broker_sbom:bom/1') must
%% produce a stable, well-formed CycloneDX 1.5 document from an injected
%% snapshot -- that is what lets a consumer diff two builds without depending on
%% a live node. The live path (`broker_sbom:bom/0' behind `GET /api/v1/sbom')
%% must enumerate the components this node actually carries, including the
%% product itself and the OTP runtime.
%%
%% The honest boundary is part of the contract: no hashes, licenses or
%% transitive C/NIF deps are invented. The tests check the fields we *do*
%% promise, not ones we deliberately omit.
-module(broker_sbom_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [bom_shape_is_stable,
     live_components_include_the_product_and_otp,
     sbom_route_serves_cyclonedx,
     sbom_route_rejects_wrong_method].

init_per_suite(Config) ->
    %% Boot the admin app so broker_core (and thus the product component and a
    %% real release version) is loaded; ephemeral port 0, no token.
    _ = application:load(broker_admin),
    application:set_env(broker_admin, token, <<>>),
    application:set_env(broker_admin, port, 0),
    {ok, _} = application:ensure_all_started(broker_admin),
    Config.

end_per_suite(_Config) ->
    _ = application:stop(broker_admin),
    ok.

%% A snapshot in, a deterministic document out: same input => same bytes, with
%% components sorted and every component carrying a unique bom-ref and a
%% generic purl.
bom_shape_is_stable(_Config) ->
    Spec = #{apps => [{<<"broker_core">>, <<"0.1.0">>},
                      {<<"ranch">>, <<"2.3.0">>}],
             otp => <<"29">>,
             root => {<<"unified_mq">>, <<"0.1.0">>},
             timestamp => <<"2026-12-10T00:00:00Z">>},
    Bom = broker_sbom:bom(Spec),
    #{bomFormat := <<"CycloneDX">>, specVersion := <<"1.5">>, version := 1,
      metadata := Metadata, components := Comps} = Bom,
    #{timestamp := <<"2026-12-10T00:00:00Z">>,
      tools := [#{name := <<"broker_sbom">>}],
      component := #{type := application, name := <<"unified_mq">>,
                     version := <<"0.1.0">>}} = Metadata,
    %% Sorted by name: broker_core, erlang/otp, ranch.
    ?assertEqual([<<"broker_core">>, <<"erlang/otp">>, <<"ranch">>],
                 [maps:get(name, C) || C <- Comps]),
    %% erlang/otp is a framework; the apps are libraries.
    [Otp] = [C || #{name := <<"erlang/otp">>} = C <- Comps],
    ?assertEqual(framework, maps:get(type, Otp)),
    [?assertEqual(library, maps:get(type, C))
     || #{name := N} = C <- Comps, N =/= <<"erlang/otp">>],
    %% Unique bom-refs, and every component has a generic purl matching its ref.
    Refs = [maps:get('bom-ref', C) || C <- Comps],
    ?assertEqual(length(Refs), length(lists:usort(Refs))),
    [?assertEqual(<<"pkg:generic/", (maps:get('bom-ref', C))/binary>>,
                 maps:get(purl, C)) || C <- Comps],
    %% The pure builder is reproducible.
    ?assertEqual(Bom, broker_sbom:bom(Spec)),
    ok.

%% The live enumeration sees the product (broker_core is loaded because the
%% admin app depends on it) and represents OTP as one framework component.
live_components_include_the_product_and_otp(_Config) ->
    Pairs = broker_sbom:components(),
    ?assert(is_list(Pairs)),
    ?assert(lists:all(fun({N, V}) -> is_binary(N) andalso is_binary(V) end, Pairs)),
    Names = [N || {N, _} <- Pairs],
    ?assert(lists:member(<<"broker_core">>, Names)),
    ?assert(lists:member(<<"broker_admin">>, Names)),
    #{metadata := #{component := #{name := <<"unified_mq">>}},
      components := Comps} = broker_sbom:bom(),
    Cnames = [maps:get(name, C) || C <- Comps],
    ?assert(lists:member(<<"erlang/otp">>, Cnames)),
    ?assert(lists:member(<<"broker_core">>, Cnames)),
    ok.

%% The route returns a JSON CycloneDX document (not the raw map): the consumer
%% gets `application/json` and a `bomFormat` it can gate on.
sbom_route_serves_cyclonedx(_Config) ->
    {200, CType, Body} = broker_admin_http:handle(get, <<"/api/v1/sbom">>, #{}, <<>>),
    ?assertEqual(<<"application/json">>, CType),
    Decoded = json:decode(iolist_to_binary(Body)),
    #{<<"bomFormat">> := <<"CycloneDX">>,
      <<"specVersion">> := <<"1.5">>,
      <<"version">> := 1,
      <<"metadata">> := #{<<"component">> :=
                              #{<<"name">> := <<"unified_mq">>,
                                <<"type">> := <<"application">>}},
      <<"components">> := Comps} = Decoded,
    ?assert(is_list(Comps)),
    ?assert(length(Comps) >= 1),
    %% Components are JSON objects with the promised fields.
    [?assertMatch(#{<<"type">> := _, <<"name">> := _, <<"version">> := _,
                    <<"bom-ref">> := _, <<"purl">> := _}, C) || C <- Comps],
    ok.

%% Only GET serves the SBOM; any other method is a closed 405.
sbom_route_rejects_wrong_method(_Config) ->
    {405, _, _} = broker_admin_http:handle(post, <<"/api/v1/sbom">>, #{}, <<>>),
    {405, _, _} = broker_admin_http:handle(delete, <<"/api/v1/sbom">>, #{}, <<>>),
    ok.