-module(broker_security_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Audit = #{id => broker_audit,
              start => {broker_audit, start_link, []},
              restart => permanent,
              shutdown => 5000,
              type => worker,
              modules => [broker_audit]},
    Revocation = #{id => broker_revocation,
                   start => {broker_revocation, start_link, []},
                   restart => permanent,
                   shutdown => 5000,
                   type => worker,
                   modules => [broker_revocation]},
    %% ADR-049: the JWKS cache exists only when JWT verification is enabled.
    %% Disabled (the default) means zero extra processes and zero network.
    Children = case broker_security:jwt_enabled() of
                   true -> [Audit, Revocation, jwks_child()];
                   false -> [Audit, Revocation]
               end,
    {ok, {#{strategy => one_for_all, intensity => 1, period => 5},
          Children}}.

jwks_child() ->
    #{id => broker_security_jwks,
      start => {broker_security_jwks, start_link, []},
      restart => permanent,
      shutdown => 5000,
      type => worker,
      modules => [broker_security_jwks]}.
