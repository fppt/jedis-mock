This directory contains some tests from the [Valkey](https://github.com/valkey-io/valkey) test suite.
They are distributed under the BSD 3-Clause License, see [COPYING](COPYING).

These tests cover a significant part of the functionality of Valkey/Redis.

New and updated tests are borrowed from Valkey only. Some of the files were historically taken
from earlier versions of [Redis](https://github.com/redis/redis), which Valkey is a fork of.

To run these tests, first you need to make sure that the following conditions are met:

* `tcl-tls`installed
* The necessary certificates have been generated

Certificates can be generated using:

    % ./gen-test-certs.sh
    
When all the conditions are met, run the tests with the following command:

    % ./runtest --host <host> --port <port>
    
For more flexible testing, see the [original Valkey tests](https://github.com/valkey-io/valkey/tree/unstable/tests)

NOTE: do not forget to comment out the content of `assert_encoding` from `support/test`, as encodings are not 
supported by JedisMock.
