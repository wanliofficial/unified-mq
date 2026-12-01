%% @doc Minimal CBOR **encoder** for the two fixed shapes OSCORE needs.
%%
%% OSCORE (RFC 8613) derives keys from an `info' array (§3.2.1) and builds
%% `external_aad' from an `aad_array' (§5.4). Both are CBOR (RFC 8610), and
%% both go *into* the HKDF/AEAD -- nothing CBOR ever arrives from the wire:
%% on the wire OSCORE is header-compressed (an OSCORE option plus ciphertext,
%% §6), so the parts that would need decoding (`kid', Partial IV, `kid
%% context') are bit fields of that option, not CBOR.
%%
%% That is why there is no decoder here. A full CBOR library would be a
%% dependency maintained for a byte format this server never receives.
%%
%% The supported subset is exactly what the two arrays use: unsigned and
%% negative integers, byte strings, text strings (`{text, Bin}'), `null',
%% booleans and arrays. Everything else raises `function_clause' on purpose --
%% a silently mis-encoded AAD produces a tag mismatch that looks like a key
%% problem.
-module(coap_oscore_cbor).

-export([encode/1]).

-spec encode(term()) -> binary().
encode(N) when is_integer(N), N >= 0 ->
    major(0, N);
encode(N) when is_integer(N), N < 0 ->
    major(1, -1 - N);
encode(null) ->
    <<16#F6>>;
encode(false) ->
    <<16#F4>>;
encode(true) ->
    <<16#F5>>;
encode({text, Bin}) when is_binary(Bin) ->
    <<(head(3, byte_size(Bin)))/binary, Bin/binary>>;
encode(Bin) when is_binary(Bin) ->
    <<(head(2, byte_size(Bin)))/binary, Bin/binary>>;
encode(List) when is_list(List) ->
    <<(head(4, length(List)))/binary,
      (iolist_to_binary([encode(Element) || Element <- List]))/binary>>.

head(Major, N) ->
    major(Major, N).

%% Major type in the high 3 bits, argument in the low 5 with the 24/25/26
%% escapes into 1/2/4 extra bytes (RFC 8610 §3). `-1 - N` maps a negative
%% integer onto major type 1. OSCORE's arrays never exceed 65535 bytes, but
%% the 4-byte form costs two lines and keeps the encoder honest.
major(Major, N) when N < 24 -> <<((Major bsl 5) bor N):8>>;
major(Major, N) when N < 256 -> <<((Major bsl 5) bor 24):8, N:8>>;
major(Major, N) when N < 65536 -> <<((Major bsl 5) bor 25):8, N:16>>;
major(Major, N) when N < 4294967296 -> <<((Major bsl 5) bor 26):8, N:32>>;
major(Major, N) -> <<((Major bsl 5) bor 27):8, N:64>>.
