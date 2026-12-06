%% @doc JT/T 1078-2016 realtime audio/video stream front-end.
%%
%% Two postures:
%%   * `enabled => false' (the ship default): the supervisor starts with no
%%     children at all -- zero sockets.
%%   * `enabled => true': one ranch listener per `listeners' entry, each
%%     accepting media connections.
%%
%% Credential guard: JT/T 1078 media packets carry only a 6/10-byte BCD SIM,
%% which is a terminal identifier, not a provable secret, so
%% `broker_security.require_auth' naming `jt1078' refuses to start. Other
%% protocol names leave this app alone.
-module(broker_proto_jt1078_app).
-behaviour(application).
-export([start/2, stop/1]).

start(_Type, _Args) ->
    case enabled() of
        false -> broker_proto_jt1078_sup:start_link();
        true ->
            case guard() of
                ok -> broker_proto_jt1078_sup:start_link();
                {error, Reason} -> {error, Reason}
            end
    end.

stop(_State) -> ok.

enabled() -> application:get_env(broker_proto_jt1078, enabled, false) =:= true.

guard() ->
    case lists:member(<<"jt1078">>, require_auth_list()) of
        true -> {error, {require_auth_unsupported, jt1078}};
        false -> ok
    end.

require_auth_list() ->
    case application:get_env(broker_security, require_auth, []) of
        List when is_list(List) -> [P || P <- List, is_binary(P)];
        _ -> []
    end.