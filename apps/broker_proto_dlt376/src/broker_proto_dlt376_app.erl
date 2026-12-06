%% @doc DL/T 376.1 power-utility data-acquisition front-end.
%%
%% Two postures:
%%   * `enabled => false' (the ship default): the supervisor starts with no
%%     children at all -- zero sockets.
%%   * `enabled => true': one ranch listener per `listeners' entry.
%%
%% Credential guard: DL/T 376.1 has no provable identity in the frame (only a
%% 5-byte address, which is an identifier, not a secret), so
%% `broker_security.require_auth' naming `dlt376' refuses to start. Other
%% protocol names leave this app alone.
-module(broker_proto_dlt376_app).
-behaviour(application).
-export([start/2, stop/1]).

start(_Type, _Args) ->
    case enabled() of
        false -> broker_proto_dlt376_sup:start_link();
        true ->
            case guard() of
                ok -> broker_proto_dlt376_sup:start_link();
                {error, Reason} -> {error, Reason}
            end
    end.

stop(_State) -> ok.

enabled() -> application:get_env(broker_proto_dlt376, enabled, false) =:= true.

guard() ->
    case lists:member(<<"dlt376">>, require_auth_list()) of
        true -> {error, {require_auth_unsupported, dlt376}};
        false -> ok
    end.

require_auth_list() ->
    case application:get_env(broker_security, require_auth, []) of
        List when is_list(List) -> [P || P <- List, is_binary(P)];
        _ -> []
    end.