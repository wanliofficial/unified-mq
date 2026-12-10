%% @doc CycloneDX 1.5 software bill of materials for this release (gap #8).
%%
%% An SBOM answers "what exactly is in this build?" for a consumer who has to
%% audit or patch it. Everything here is derived from real, queryable data: the
%% broker_* applications and the third-party runtime libraries that are actually
%% loaded, each with its `vsn' from its `.app' file, plus the OTP runtime as one
%% framework component. Nothing is a hard-coded marketing string.
%%
%% == Honest boundary ==
%%
%% This is an *enumeration* SBOM: name + version + a generic purl per component.
%% It deliberately does **not** claim hashes, licenses or transitive C/NIF
%% dependencies -- the `.app' files carry no license metadata, and hashing every
%% beam is a build-artifact step, not a live query. A consumer that needs SLSA
%% provenance, VEX statements or artifact digests must not read them out of
%% this; those remain part of gap #8.
%%
%% The purl uses the `pkg:generic' type on purpose: these components are vendored
%% or in-tree, not published to the Erlang `hex' registry, so claiming a
%% registry-qualified purl would be false.
-module(broker_sbom).

-export([bom/0, bom/1, components/0, components/2]).

%% CycloneDX version we emit. 1.5 is the widely-consumed stable schema.
-define(SPEC_VERSION, "1.5").

%% The third-party runtime libraries we ship. `proper' is test-only, and
%% `quicer' is optional (only loaded by the QUIC listener), so presence in
%% `loaded_applications/0' is the source of truth -- never a fixed claim.
-define(THIRD_PARTY, [ranch, ra, quicer]).

%% @doc Build an SBOM from the live node.
-spec bom() -> map().
bom() ->
    bom(#{apps => components(),
          otp => to_bin(erlang:system_info(otp_release)),
          root => {<<"unified_mq">>, release_vsn()},
          timestamp => now_rfc3339()}).

%% @doc Build an SBOM from an explicit snapshot. The pure form is what the test
%% pins: no live application state and an injected timestamp, so the document is
%% byte-for-byte reproducible.
-spec bom(map()) -> map().
bom(#{apps := Apps, otp := Otp, root := {RootName, RootVsn}} = Spec) ->
    Timestamp = maps:get(timestamp, Spec, now_rfc3339()),
    #{bomFormat => <<"CycloneDX">>,
      specVersion => list_to_binary(?SPEC_VERSION),
      version => 1,
      metadata =>
          #{timestamp => to_bin(Timestamp),
            tools => [#{vendor => <<"unified-mq">>,
                        name => <<"broker_sbom">>,
                        version => <<"0.1.0">>}],
            component => component(application, to_bin(RootName), to_bin(RootVsn))},
      components => components(Apps, Otp)}.

%% @doc The live node's components: the loaded broker_* apps plus whichever
%% third-party runtime libraries are present, as sorted `{Name, Version}' pairs.
-spec components() -> [{binary(), binary()}].
components() ->
    Loaded = application:loaded_applications(),
    Broker = [{to_bin(App), to_bin(Vsn)}
              || {App, _Desc, Vsn} <- Loaded, is_broker_app(App)],
    Third = [{to_bin(App), to_bin(Vsn)}
             || App <- ?THIRD_PARTY,
                {ok, Vsn} <- [application:get_key(App, vsn)]],
    lists:usort(Broker ++ Third).

%% @doc Turn name/version pairs plus the OTP release into CycloneDX components:
%% every app becomes a `library', the OTP runtime a `framework', sorted by name
%% so the document is stable across calls.
-spec components([{binary(), binary()}], binary() | string()) -> [map()].
components(Apps, Otp) ->
    AppComps = [component(library, to_bin(Name), to_bin(Vsn)) || {Name, Vsn} <- Apps],
    OtpComp = component(framework, <<"erlang/otp">>, to_bin(Otp)),
    lists:sort(fun(#{name := A}, #{name := B}) -> A =< B end, [OtpComp | AppComps]).

%% One CycloneDX component. `bom-ref' is `name@version' (unique because a
%% release cannot carry two versions of the same application); the generic purl
%% mirrors it so a scanner can key off either.
component(Type, Name, Vsn) ->
    #{type => Type,
      name => Name,
      version => Vsn,
      'bom-ref' => <<Name/binary, "@", Vsn/binary>>,
      purl => <<"pkg:generic/", Name/binary, "@", Vsn/binary>>}.

is_broker_app(App) ->
    lists:prefix("broker_", atom_to_list(App)).

%% The product version is the umbrella's release version (broker_core's `vsn'),
%% the same source `broker_version:release/0' uses.
release_vsn() ->
    try broker_version:release() of
        Vsn -> Vsn
    catch
        _:_ -> <<"unknown">>
    end.

now_rfc3339() ->
    to_bin(calendar:system_time_to_rfc3339(erlang:system_time(second),
                                           [{unit, second}, {offset, "Z"}])).

to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> list_to_binary(L);
to_bin(A) when is_atom(A) -> atom_to_binary(A, utf8);
to_bin(I) when is_integer(I) -> integer_to_binary(I).