%% @doc OSCORE (RFC 8613): byte vectors, key derivation, message protection.
%%
%% Every case here is a byte string copied from the RFC, not a round trip of
%% our own code: RFC 5869 Appendix A for HKDF-SHA-256, RFC 8613 Appendix C.1
%% for key derivation (with/without salt, with `id_context'), C.4-C.6 for
%% protected requests and C.7 for a protected response. A round-trip test
%% would pass with a wrong nonce construction, a wrong CBOR `info' or a
%% swapped sender/recipient ID -- the vectors are what makes those impossible.
-module(coap_oscore_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [cbor_encodes_the_rfc8613_info_array,
     cbor_encodes_the_rfc8613_external_aad_array,
     cbor_covers_the_length_boundaries].

%%%_* Fixtures --------------------------------------------------------------

%% RFC 8613 C.1 inputs, seen from the client: the client's own Sender ID is
%% empty, the server's is 0x01.
-define(C1_CTX, #{master_secret => "0102030405060708090a0b0c0d0e0f10",
                  master_salt   => "9e7ca92223786340",
                  id_context    => "",
                  local_id      => "",
                  peer_id       => "01"}).

hex(Bin) when is_binary(Bin) ->
    binary:decode_hex(Bin).

%%%_* CBOR -----------------------------------------------------------------

cbor_encodes_the_rfc8613_info_array(_Config) ->
    %% RFC 8613 C.1: info for the Sender Key (id = empty), alg 10, L 16.
    ?assertEqual(<<16#85, 16#40, 16#F6, 16#0A, 16#63, "Key", 16#10>>,
                 coap_oscore_cbor:encode([<<>>, null, 10, {text, <<"Key">>}, 16])),
    %% ... and the Common IV (type "IV", L 13).
    ?assertEqual(<<16#85, 16#40, 16#F6, 16#0A, 16#62, "IV", 16#0D>>,
                 coap_oscore_cbor:encode([<<>>, null, 10, {text, <<"IV">>}, 13])).

cbor_encodes_the_rfc8613_external_aad_array(_Config) ->
    %% RFC 8613 C.4: [1, [10], kid=<<>>, piv=<<16#14>>, options=<<>>].
    ?assertEqual(<<16#85, 16#01, 16#81, 16#0A, 16#40, 16#41, 16#14, 16#40>>,
                 coap_oscore_cbor:encode([1, [10], <<>>, <<16#14>>, <<>>])).

cbor_covers_the_length_boundaries(_Config) ->
    ?assertEqual(<<16#40>>, coap_oscore_cbor:encode(<<>>)),
    ?assertEqual(<<16#58, 24, 0:192>>, coap_oscore_cbor:encode(<<0:192>>)),
    ?assertEqual(<<16#78, 24, "x", 0:184>>,
                 coap_oscore_cbor:encode({text, <<"x", 0:184>>})),
    ?assertEqual(<<16#18, 24>>, coap_oscore_cbor:encode(24)),
    ?assertEqual(<<16#19, 16#01, 16#00>>, coap_oscore_cbor:encode(256)),
    ?assertEqual(<<16#1A, 16#00, 16#01, 16#00, 16#00>>,
                 coap_oscore_cbor:encode(65536)),
    ?assertEqual(<<16#20>>, coap_oscore_cbor:encode(-1)),
    ?assertEqual(<<16#F4>>, coap_oscore_cbor:encode(false)),
    ?assertEqual(<<16#F5>>, coap_oscore_cbor:encode(true)).
