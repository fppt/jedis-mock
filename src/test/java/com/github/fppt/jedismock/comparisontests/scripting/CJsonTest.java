package com.github.fppt.jedismock.comparisontests.scripting;

import com.github.fppt.jedismock.comparisontests.KeyValueStore;
import org.atpfivt.elara.api.ComparisonTest;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.util.Collections;

import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ComparisonTest(source = KeyValueStore.class)
class CJsonTest {

    @Test
    void evalCjsonEncodeJustBooleanTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode(true)"))
                .isEqualTo(Boolean.TRUE.toString());
    }

    @Test
    void evalCjsonEncodeJustIntegerTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode(100)"))
                .isEqualTo("100");
    }

    @Test
    void evalCjsonEncodeJustDoubleTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode(100.01)"))
                .isEqualTo("100.01");
    }

    @Test
    void evalCjsonEncodeJustStringTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode('str')"))
                .isEqualTo("\"str\"");
    }

    @Test
    void evalCjsonEncodeJustNilTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode(nil)"))
                .isEqualTo("null");
    }

    @Test
    void evalCjsonEncodeJsonBooleanTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({['foo'] = true})"))
                .isEqualTo("{\"foo\":true}");
    }

    @Test
    void evalCjsonEncodeJsonIntegerTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({['foo'] = 100})"))
                .isEqualTo("{\"foo\":100}");
    }

    @Test
    void evalCjsonEncodeJsonDoubleTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({['foo'] = 100.01})"))
                .isEqualTo("{\"foo\":100.01}");
    }

    @Test
    void evalCjsonEncodeNestedJsonTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({['foo'] = {['bar'] = 'baz'}})"))
                .isEqualTo("{\"foo\":{\"bar\":\"baz\"}}");
    }

    @Test
    void evalCjsonEncodeNestedJsonArrayTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({['foo'] = {'bar', 'baz'}})"))
                .isEqualTo("{\"foo\":[\"bar\",\"baz\"]}");
    }

    @Test
    void evalCjsonEncodeJsonArrayTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({{['foo'] = 'bar'}})"))
                .isEqualTo("[{\"foo\":\"bar\"}]");
    }

    @Test
    void evalCjsonEncodeJsonNullTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({['foo'] = nil})"))
                .isEqualTo("{}");
    }

    @Test
    void evalCjsonEncodeEmptyTableTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({})"))
                .isEqualTo("{}");
    }

    @Test
    void evalCjsonDecodeJustBooleanTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('true')"))
                .isEqualTo(1L);
    }

    @Test
    void evalCjsonDecodeJustIntegerTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('100')"))
                .isEqualTo(100L);
    }

    @Test
    void evalCjsonDecodeJustDoubleTest(Jedis jedis) {
        assertThat(jedis.eval("return tostring(cjson.decode('100.01'))"))
                .isEqualTo("100.01");
    }

    @Test
    void evalCjsonDecodeJustQuotedStringTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('\"str\"')"))
                .isEqualTo("str");
    }

    @Test
    void evalCjsonDecodeJustNullTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('null')"))
                .isNull();
    }

    @Test
    void evalCjsonDecodeJsonBooleanTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('{\"foo\":true}')['foo']"))
                .isEqualTo(1L);
    }

    @Test
    void evalCjsonDecodeJsonNullTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('{\"foo\":null}')['foo']"))
                .isNull();
    }

    @Test
    void evalCjsonDecodeJsonArrayTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('[{\"foo\":[{\"bar\":\"baz\"}]}]')[1]['foo'][1]['bar']"))
                .isEqualTo("baz");
    }

    @Test
    void evalCjsonDecodeNestedJsonTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('{\"foo\":{\"bar\":\"baz\"}}')['foo']['bar']"))
                .isEqualTo("baz");
    }

    @Test
    void evalCjsonDecodeJsonArray(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('[{\"foo\":\"bar\"}]')[1]['foo']"))
                .isEqualTo("bar");
    }

    @Test
    void evalCjsonDecodeNilTest(Jedis jedis) {
        assertThatThrownBy(() -> jedis.eval("return cjson.decode(nil)"))
                .isInstanceOf(JedisDataException.class);
    }

    @Test
    void evalCjsonDecodeJustStringTest(Jedis jedis) {
        assertThatThrownBy(() -> jedis.eval("return cjson.decode('invalid')"))
                .isInstanceOf(JedisDataException.class);
    }

    @Test
    void evalCjsonDecodeInvalidJsonTest(Jedis jedis) {
        assertThatThrownBy(() -> jedis.eval("return cjson.decode('{\"foo\":\"bar\"')"))
                .isInstanceOf(JedisDataException.class);
    }

    @Test
    void evalCjsonDecodeEmptyTableTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('{}')"))
                .isEqualTo(Collections.emptyList());
    }

    @Test
    void evalCjsonDecodeEmptyArrayTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('[]')"))
                .isEqualTo(Collections.emptyList());
    }

    @Test
    void evalCjsonDecodeNumeric(Jedis jedis) {
        String script = "return table.concat(\n"
                + "cjson.decode(\n"
                + "\"[0.0, -5e3, -1, 1023.2, 0e10]\"), \" \")";
        assertThat(jedis.eval(script)).isEqualTo("0 -5000 -1 1023.2 0");
    }

    @Test
    void evalCjsonSmokeMapTest(Jedis jedis) {
        String string = "local some_map = {\n"
                + "    s1 = \"Some string\",\n"
                + "    n1 = 100,\n"
                + "    n2 = 100.01,\n"
                + "    a1 = { \"Some\", \"String\", \"Array\" },\n"
                + "    nil1 = nil,\n"
                + "    b1 = true,\n"
                + "    b2 = false\n"
                + "}\n"
                + "local encoded = cjson.encode(some_map)\n"
                + "local decoded = cjson.decode(encoded)\n"
                + "return table.concat(some_map) == table.concat(decoded)\n";
        assertThat(jedis.eval(string)).isEqualTo(1L);
    }

    @Test
    void evalCjsonEncodeInvalidKeyBooleanTest(Jedis jedis) {
        String script = "local invalid_map = {}\n"
                + "invalid_map[false] = 'false'\n"
                + "local ok, _ = pcall(cjson.encode, invalid_map)\n"
                + "return ok == false";
        assertThat(jedis.eval(script)).isEqualTo(1L);
    }

    @Test
    void evalCjsonEncodeInvalidKeyTableTest(Jedis jedis) {
        String script = "local invalid_map = {}\n"
                + "invalid_map[{}] = 'table'\n"
                + "local ok, _ = pcall(cjson.encode, invalid_map)\n"
                + "return ok == false";
        assertThat(jedis.eval(script)).isEqualTo(1L);
    }

    @Test
    void evalCjsonEncodeDocsExampleTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({ ['foo'] = 'bar' })"))
                .isEqualTo("{\"foo\":\"bar\"}");
    }

    @Test
    void evalCjsonDecodeDocsExampleTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.decode('{\"foo\":\"bar\"}')['foo']"))
                .isEqualTo("bar");
    }

    @Test
    void evalCjsonIsReadOnlyTable(Jedis jedis) {
        assertThatThrownBy(() -> jedis.eval("cjson.encode = function() return 1 end"))
                .isInstanceOf(JedisDataException.class)
                .hasMessageContaining("Attempt to modify a readonly table");
    }

    // unsupported cjson features
    @Test
    @Disabled("luaj doesn't pass nil values in org.luaj.vm2.LuaTable: current mock result = {\"1\":1,\"3\":3}")
    void evalCjsonEncodeJustArrayTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({1, nil, 3})"))
                .isEqualTo("[1,null,3]");
    }

    @Test
    @Disabled("LuaJ doesn't pass nil values in org.luaj.vm2.LuaTable."
            + " current mock result = {\"1\":1,\"2\":\"str\",\"3\":true,\"5\":[1,2],\"6\":{\"foo\":\"bar\"}}")
    void evalCjsonEncodeArrayWithMixedTypesTest(Jedis jedis) {
        assertThat(jedis.eval("return cjson.encode({1, 'str', true, nil, {1, 2}, {['foo'] = 'bar'}})"))
                .isEqualTo("[1,\"str\",true,null,[1,2],{\"foo\":\"bar\"}]");
    }

    @Test
    @Disabled("Lua treats nil values in array as end of array. Current mock result = [1]")
    void evalCjsonDecodeJsonArrayWithNilTest(Jedis jedis) {
        String script = "local decoded = cjson.decode('{\"foo\":[1, null, 3]}')\n"
                + "return {decoded['foo'][1], decoded['foo'][2], decoded['foo'][3]}";
        assertThat(jedis.eval(script))
                .isEqualTo(asList(1L, null, 3L));
    }

    @Test
    @Disabled("JedisMock doesn't convert scientific notation numbers to decimal. Current mock result = 3.0E-4")
    void evalCjsonDecodeScientificNotationNumber(Jedis jedis) {
        String script = "return table.concat(cjson.decode('[3.0e-4]'), ' ')";
        assertThat(jedis.eval(script)).isEqualTo("0.0003");
    }
}
