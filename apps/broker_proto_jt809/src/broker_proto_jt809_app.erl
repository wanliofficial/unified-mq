%% @doc JT/T 809 platform-to-platform front-end.
%%
%% Two postures:
%%   * `enabled => false' (the ship default): the supervisor starts with no
%%     children at all -- zero sockets.
%%   * `enabled => true': one ranch listener per `listeners' entry.
%%
%% Credential guard: JT/T 809 carries a 4-byte GNSS center id and a 4-byte
%% sequence number, neither a provable secret, so `broker_security.require_auth'
%% naming `jt809' refuses to start.
-module(broker_proto_jt809_app).
-behaviour(application).
-export([start/2, stop/1]).

start(_Type, _Args) ->
    case enabled() of
        false -> broker_proto_jt809_sup:start_link();
        true ->
            case guard() of
                ok -> broker_proto_jt809_sup:start_link();
                {error, Reason} -> {error, Reason}
            end
    end.

stop(_State) -> ok.

enabled() -> application:get_env(broker_proto_jt809, enabled, false) =:= true.

guard() ->
    case lists:member(<<"jt809">>, require_auth_list()) of
        true -> {error, {require_auth_unsupported, jt809}};
        false -> ok
    end.

require_auth_list() ->
    case application:get_env(broker_security, require_auth, []) of
        List when is_list(List) -> [P || P <- List, is_binary(P)];
        _ -> []
    end.
