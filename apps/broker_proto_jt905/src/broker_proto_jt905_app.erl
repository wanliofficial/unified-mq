%% @doc JT/T 905 taxi front-end.
%%
%% Two postures:
%%   * `enabled => false' (the ship default): the supervisor starts with no
%%     children at all -- zero sockets.
%%   * `enabled => true': one ranch listener per `listeners' entry.
%%
%% Credential guard: JT/T 905 carries a 6-byte BCD ISU identifier and a 2-byte
%% sequence number, neither a provable secret, so `broker_security.require_auth'
%% naming `jt905' refuses to start.
-module(broker_proto_jt905_app).
-behaviour(application).
-export([start/2, stop/1]).

start(_Type, _Args) ->
    case enabled() of
        false -> broker_proto_jt905_sup:start_link();
        true ->
            case guard() of
                ok -> broker_proto_jt905_sup:start_link();
                {error, Reason} -> {error, Reason}
            end
    end.

stop(_State) -> ok.

enabled() -> application:get_env(broker_proto_jt905, enabled, false) =:= true.

guard() ->
    case lists:member(<<"jt905">>, require_auth_list()) of
        true -> {error, {require_auth_unsupported, jt905}};
        false -> ok
    end.

require_auth_list() ->
    case application:get_env(broker_security, require_auth, []) of
        List when is_list(List) -> [P || P <- List, is_binary(P)];
        _ -> []
    end.
