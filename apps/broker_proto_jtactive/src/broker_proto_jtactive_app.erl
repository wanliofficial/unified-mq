%% @doc JT/T active-safety attachment front-end.
%%
%% Two postures:
%%   * `enabled => false' (the ship default): the supervisor starts with no
%%     children at all -- zero sockets.
%%   * `enabled => true': one ranch listener per `listeners' entry.
%%
%% Credential guard: an attachment chunk carries a 50-byte file name and a byte
%% offset, neither a secret nor a challenge, so `broker_security.require_auth'
%% naming `jtactive' refuses to start.
-module(broker_proto_jtactive_app).
-behaviour(application).
-export([start/2, stop/1]).

start(_Type, _Args) ->
    case enabled() of
        false -> broker_proto_jtactive_sup:start_link();
        true ->
            case guard() of
                ok -> broker_proto_jtactive_sup:start_link();
                {error, Reason} -> {error, Reason}
            end
    end.

stop(_State) -> ok.

enabled() -> application:get_env(broker_proto_jtactive, enabled, false) =:= true.

guard() ->
    case lists:member(<<"jtactive">>, require_auth_list()) of
        true -> {error, {require_auth_unsupported, jtactive}};
        false -> ok
    end.

require_auth_list() ->
    case application:get_env(broker_security, require_auth, []) of
        List when is_list(List) -> [P || P <- List, is_binary(P)];
        _ -> []
    end.
