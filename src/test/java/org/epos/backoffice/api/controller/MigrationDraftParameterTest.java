package org.epos.backoffice.api.util;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;
import org.epos.eposdatamodel.Mapping;
import org.epos.eposdatamodel.Operation;
import org.epos.eposdatamodel.Category;
import org.epos.eposdatamodel.LinkedEntity;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MigrationDraftParameterTest {
    @Test
    void usesProviderDefaultForEmptyWmsAndWmtsStyleMappings() {
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject wms = MigrationExecution.buildOgcService("WMS",
                    "https://example.org/ows?service=WMS&layers=layer", List.of(mapping("styles", null, "")));
            JsonObject wmsLayer = wms.getAsJsonArray("layers").get(0).getAsJsonObject();
            assertEquals("", wmsLayer.get("default_style").getAsString());
            assertEquals("", wmsLayer.getAsJsonArray("styles").get(0).getAsString());
            JsonObject wmts = MigrationExecution.buildOgcService("WMTS",
                    "https://example.org/ows?service=WMTS&layer=layer", List.of(mapping("style", null, "")));
            JsonObject wmtsLayer = wmts.getAsJsonArray("layers").get(0).getAsJsonObject();
            assertEquals(false, wmtsLayer.has("default_style"));
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(2, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .filter(event -> event.getAsJsonObject().get("action").getAsString().equals("ogc_style_defaulted")).count());
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }

    @Test
    void omitsComplexFilterAndContinuesIngestion() {
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject service = MigrationExecution.buildOgcService("WFS",
                    "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&filter=bbox({minx},{maxx})&tenant=one",
                    List.of(mapping("outputFormat", "json")));
            assertEquals("https://example.org/ows?tenant=one", service.get("get_feature_template_url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("ogc_filter_omitted")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void omitsUnsupportedWmsFilterForIngestion() {
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject service = MigrationExecution.buildOgcService("WMS",
                    "https://example.org/ows?service=WMS&version=1.3.0&layers=layer&CQL_FILTER=BBOX({west,south,east,north})",
                    List.of(mapping("layers", "layer", "layer"), mapping("styles", "", "")));
            assertEquals("https://example.org/ows?version=1.3.0&service=WMS&request=GetCapabilities", service.get("capabilities_url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("ogc_filter_omitted")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void keepsFirstBboxAndOmitsRepeatedBbox() {
        MigrationExecution.beginMigrationDebug();
        try {
            MigrationExecution.OgcTemplate template = new MigrationExecution.OgcTemplate(
                    "https://example.org/ows?bbox={south,west,north,east}&bbox={west,south,east,north}");
            assertEquals(1, template.compositeQueries.size());
            assertEquals("{south,west,north,east}", template.compositeQueries.get("bbox"));
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("ogc_duplicate_bbox_omitted")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void keepsFirstBboxAndOmitsRepeatedHttpBbox() {
        JsonObject service = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api?bbox={south,west,north,east}&bbox={west,south,east,north}","parameters":[
                {"name":"south","label":"South","kind":"STRING","location":"QUERY","role":"MIN_LAT","default":["1"],"required":true,"read_only":false},
                {"name":"west","label":"West","kind":"STRING","location":"QUERY","role":"MIN_LON","default":["2"],"required":true,"read_only":false},
                {"name":"north","label":"North","kind":"STRING","location":"QUERY","role":"MAX_LAT","default":["3"],"required":true,"read_only":false},
                {"name":"east","label":"East","kind":"STRING","location":"QUERY","role":"MAX_LON","default":["4"],"required":true,"read_only":false}]}
                """).getAsJsonObject();
        JsonObject payload = JsonParser.parseString("{\"metadata\":{\"distributions\":[{}]}}").getAsJsonObject();
        payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0).getAsJsonObject().add("web_service", service);
        MigrationExecution.beginMigrationDebug();
        try {
            MigrationExecution.normalizeDraftParameters(payload);
            assertEquals(1, service.getAsJsonArray("parameters").size());
            assertEquals("{{.south}},{{.west}},{{.north}},{{.east}}", service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("template").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("duplicate_bbox_omitted")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void combinesVisibilityFromCaseInsensitiveFormatsAndGeographicServiceType() {
        Mapping formats = new Mapping();
        formats.setParamValue(List.of("application/EPOS.GEO+JSON", "APPLICATION/COVJSON"));
        assertEquals(List.of("MAP", "TABLE", "GRAPH"), MigrationExecution.visibleOn(List.of(formats), null));
        assertEquals(List.of("MAP"), MigrationExecution.visibleOn(List.of(formats), List.of("application/covjson"), "WMS"));
        for (String type : List.of("wmts", "WFS")) {
            assertEquals(List.of("MAP", "TABLE"), MigrationExecution.visibleOn(List.of(), type));
            assertEquals(List.of("MAP", "TABLE", "GRAPH"), MigrationExecution.visibleOn(List.of(formats), type));
        }
        formats.setParamValue(List.of());
        formats.setDefaultValue("application/GeoJSON");
        assertEquals(List.of("MAP", "TABLE"), MigrationExecution.visibleOn(List.of(formats), null));
        assertEquals(null, MigrationExecution.visibleOn(List.of(), null));
    }
    @Test
    void includesOperationReturnsInVisibility() {
        assertEquals(List.of("MAP", "TABLE"), MigrationExecution.visibleOn(List.of(), List.of("application/geo+json"), null));
        assertEquals(List.of("MAP", "GRAPH"), MigrationExecution.visibleOn(List.of(), List.of("APPLICATION/COVJSON"), null));
        Mapping format = new Mapping();
        format.setDefaultValue("application/geo+json");
        assertEquals(List.of("MAP", "TABLE", "GRAPH"), MigrationExecution.visibleOn(List.of(format), List.of("application/cov+json"), null));
        assertEquals(List.of("MAP", "TABLE", "GRAPH"), MigrationExecution.visibleOn(List.of(), List.of("application/cov+json"), "WFS"));
        assertEquals(null, MigrationExecution.visibleOn(List.of(), List.of("application/json"), null));
        assertEquals(null, MigrationExecution.visibleOn(null, null, null));
    }
    private static Mapping mapping(String name, String value, String... choices) {
        Mapping mapping = new Mapping();
        mapping.setVariable(name);
        mapping.setDefaultValue(value);
        mapping.setParamValue(List.of(choices));
        return mapping;
    }

    @Test
    void auditsSourceStructureWithoutCopyingQueryOrDefaults() {
        Operation operation = new Operation();
        operation.setTemplate("https://example.org/api?token=private-value&bbox={west,east}");
        Mapping west = mapping("west", "private-default", "private-choice");
        west.setRange("number");
        MigrationExecution.beginMigrationDebug();
        try {
            MigrationExecution.recordOperationAudit(operation, List.of(west));
            var events = MigrationExecution.endMigrationDebug();
            JsonObject audit = events.get(0).getAsJsonObject();
            assertEquals("source_operation_audit", audit.get("action").getAsString());
            assertEquals(64, audit.get("template_sha256").getAsString().length());
            assertEquals(true, audit.getAsJsonArray("mappings").get(0).getAsJsonObject().get("has_default").getAsBoolean());
            assertEquals(false, audit.toString().contains("private-"));
            assertEquals("west", audit.getAsJsonArray("template_expressions").get(0).getAsJsonObject().getAsJsonArray("variables").get(0).getAsString());
            assertEquals("east", audit.getAsJsonArray("template_expressions").get(0).getAsJsonObject().getAsJsonArray("variables").get(1).getAsString());
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }

    @Test
    void migratesCqlBboxOnlyWithFourUnambiguousRoles() {
        Mapping west = mapping("west", "-10"); west.setProperty("schema:west");
        Mapping south = mapping("south", "20"); south.setProperty("schema:south");
        Mapping east = mapping("east", "10"); east.setProperty("schema:east");
        Mapping north = mapping("north", "30"); north.setProperty("schema:north");
        String source = "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&CQL_FILTER=BBOX(geometry,{west,south,east,north})";
        JsonObject service = MigrationExecution.buildOgcService("WFS", source, List.of(mapping("outputFormat", "json"), west, south, east, north));
        JsonObject filter = service.getAsJsonArray("parameters").get(0).getAsJsonObject();
        assertEquals("CQL_FILTER", filter.get("name").getAsString());
        assertEquals("BBOX(geometry,{{.west}},{{.south}},{{.east}},{{.north}})", filter.get("template").getAsString());
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source, List.of(mapping("outputFormat", "json"), west, south, east)));
        for (String expression : List.of("BBOX(geometry,{west},{south},{east},{north})",
                "BBOX%28geometry%2C%7Bwest%7D%2C%7Bsouth%7D%2C%7Beast%7D%2C%7Bnorth%7D%29")) {
            JsonObject converted = MigrationExecution.buildOgcService("WFS",
                    "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&CQL_FILTER=" + expression,
                    List.of(mapping("outputFormat", "json"), west, south, east, north));
            assertEquals("BBOX(geometry,{{.west}},{{.south}},{{.east}},{{.north}})",
                    converted.getAsJsonArray("parameters").get(0).getAsJsonObject().get("template").getAsString());
        }
        assertEquals(false, MigrationExecution.isSafeCqlBbox("BBOX(geometry,{west},{south},{east},{north}) OR 1=1"));
        assertEquals(false, MigrationExecution.isSafeCqlBbox("BBOX({geometry},{west},{south},{east},{north})"));
    }

    @Test
    void preservesFixedNumericAndBooleanCqlPredicates() {
        Mapping west = mapping("west", "-10"); west.setProperty("schema:west");
        Mapping south = mapping("south", "20"); south.setProperty("schema:south");
        Mapping east = mapping("east", "10"); east.setProperty("schema:east");
        Mapping north = mapping("north", "30"); north.setProperty("schema:north");
        String expression = "BBOX(geometry,{west,south,east,north})%20AND%20magnitude%3E%3D2.5%20AND%20active%3DTRUE";
        JsonObject service = MigrationExecution.buildOgcService("WFS",
                "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&CQL_FILTER=" + expression,
                List.of(mapping("outputFormat", "json"), west, south, east, north));
        assertEquals("BBOX(geometry,{{.west}},{{.south}},{{.east}},{{.north}}) AND magnitude>=2.5 AND active=TRUE",
                service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("template").getAsString());
        assertEquals(true, MigrationExecution.isSafeCqlBbox("BBOX(geometry,{west,south,east,north}) AND name='x'"));
        assertEquals(true, MigrationExecution.isSafeCqlBbox("BBOX(geometry,{west,south,east,north}) AND score={score}"));
        assertEquals(false, MigrationExecution.isSafeCqlBbox("BBOX(geometry,{west,south,east,north}) AND x=1 OR y=2"));
    }

    @Test
    void preservesFixedCqlStringLiteralsAndRejectsAmbiguousEscapes() {
        Mapping west = mapping("west", "-10"); west.setProperty("schema:west");
        Mapping south = mapping("south", "20"); south.setProperty("schema:south");
        Mapping east = mapping("east", "10"); east.setProperty("schema:east");
        Mapping north = mapping("north", "30"); north.setProperty("schema:north");
        String expression = "BBOX(geometry,{west,south,east,north})%20AND%20owner%3D%27O%27%27Brien%27";
        JsonObject service = MigrationExecution.buildOgcService("WFS",
                "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&CQL_FILTER=" + expression,
                List.of(mapping("outputFormat", "json"), west, south, east, north));
        assertEquals("BBOX(geometry,{{.west}},{{.south}},{{.east}},{{.north}}) AND owner='O''Brien'",
                service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("template").getAsString());
        assertEquals(false, MigrationExecution.isSafeCqlBbox("BBOX(geometry,{west,south,east,north}) AND owner='broken'quote'"));
        assertEquals(false, MigrationExecution.isSafeCqlBbox("BBOX(geometry,{west,south,east,north}) AND owner='unsafe\\value'"));
        assertEquals(false, MigrationExecution.isSafeCqlBbox("BBOX(geometry,{west,south,east,north}) AND owner='literal{brace}'"));
    }

    @Test
    void migratesTypedDynamicCqlPredicatesAndRejectsUnsafeMappings() {
        Mapping west = mapping("west", "-10"); west.setProperty("schema:west");
        Mapping south = mapping("south", "20"); south.setProperty("schema:south");
        Mapping east = mapping("east", "10"); east.setProperty("schema:east");
        Mapping north = mapping("north", "30"); north.setProperty("schema:north");
        Mapping score = mapping("score", "2.5"); score.setRange("xsd:double");
        Mapping enabled = mapping("enabled", "true"); enabled.setRange("xsd:boolean");
        String source = "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&CQL_FILTER=BBOX(geometry,{west,south,east,north})%20AND%20magnitude%3E%3D{score}%20AND%20active%3D{enabled}";
        List<Mapping> mappings = List.of(mapping("outputFormat", "json"), west, south, east, north, score, enabled);
        JsonObject service = MigrationExecution.buildOgcService("WFS", source, mappings);
        JsonObject payload = JsonParser.parseString("{\"metadata\":{\"distributions\":[{}]}}").getAsJsonObject();
        payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0).getAsJsonObject().add("web_service", service);
        MigrationExecution.normalizeDraftParameters(payload);
        JsonObject filter = service.getAsJsonArray("parameters").get(0).getAsJsonObject();
        assertEquals("BBOX(geometry,{{.west}},{{.south}},{{.east}},{{.north}}) AND magnitude>={{.score}} AND active={{.enabled}}", filter.get("template").getAsString());
        assertEquals("FLOAT", filter.getAsJsonArray("parameters").get(4).getAsJsonObject().get("kind").getAsString());
        assertEquals("BOOLEAN", filter.getAsJsonArray("parameters").get(5).getAsJsonObject().get("kind").getAsString());
        assertEquals(true, filter.getAsJsonArray("parameters").get(5).getAsJsonObject().get("default").getAsBoolean());
        score.setRange("xsd:string");
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source, mappings));
        score.setRange("xsd:double");
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source.replace("active%3D{enabled}", "active%3E{enabled}"), mappings));
    }

    @Test
    void migratesQuotedCqlStringWithEscapingFunction() {
        Mapping west = mapping("west", "-10"); west.setProperty("schema:west");
        Mapping south = mapping("south", "20"); south.setProperty("schema:south");
        Mapping east = mapping("east", "10"); east.setProperty("schema:east");
        Mapping north = mapping("north", "30"); north.setProperty("schema:north");
        Mapping country = mapping("country", "O'Brien"); country.setRange("xsd:string");
        List<Mapping> mappings = List.of(mapping("outputFormat", "json"), west, south, east, north, country);
        String source = "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&CQL_FILTER=BBOX(geometry,{west,south,east,north})%20AND%20country%3D%27{country}%27";
        JsonObject service = MigrationExecution.buildOgcService("WFS", source, mappings);
        JsonObject filter = service.getAsJsonArray("parameters").get(0).getAsJsonObject();
        assertEquals("BBOX(geometry,{{.west}},{{.south}},{{.east}},{{.north}}) AND country={{cqlString .country}}", filter.get("template").getAsString());
        country.setRange(null);
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source, mappings));
        country.setRange("string"); country.setDefaultValue("unsupported\\value");
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source, mappings));
        country.setDefaultValue("value");
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source.replace("%27{country}%27", "{country}"), mappings));
    }

    @Test
    void migratesCqlGeometryVariableOnlyWhenFixedAndReadOnly() {
        Mapping west = mapping("west", "-10"); west.setProperty("schema:west");
        Mapping south = mapping("south", "20"); south.setProperty("schema:south");
        Mapping east = mapping("east", "10"); east.setProperty("schema:east");
        Mapping north = mapping("north", "30"); north.setProperty("schema:north");
        Mapping geometry = mapping("geometry_name", "ns:shape", "ns:shape");
        geometry.setReadOnlyValue("true");
        String source = "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&CQL_FILTER=BBOX({geometry_name},{west,south,east,north})";
        List<Mapping> mappings = List.of(mapping("outputFormat", "json"), geometry, west, south, east, north);
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject service = MigrationExecution.buildOgcService("WFS", source, mappings);
            JsonObject filter = service.getAsJsonArray("parameters").get(0).getAsJsonObject();
            assertEquals("BBOX(ns:shape,{{.west}},{{.south}},{{.east}},{{.north}})", filter.get("template").getAsString());
            assertEquals(4, filter.getAsJsonArray("parameters").size());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("cql_geometry_inlined")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
        geometry.setReadOnlyValue("false");
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source, mappings));
        geometry.setReadOnlyValue("true");
        geometry.setParamValue(List.of("ns:shape", "other"));
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source, mappings));
        geometry.setParamValue(List.of("ns:shape"));
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source + "&geometry_name={geometry_name}", mappings));
        geometry.setParamValue(List.of());
        geometry.setDefaultValue("shape) OR 1=1");
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", source, mappings));
    }

    @Test
    void convertsExplicitBooleanRangesToScalarDefaults() {
        Mapping mapping = mapping("preferredOnly", "true", "true", "false");
        mapping.setRange("http://www.w3.org/2001/XMLSchema#boolean");
        assertEquals("BOOLEAN", MigrationExecution.parameterKind(mapping));
        mapping.setRange("string");
        assertEquals("STRING", MigrationExecution.parameterKind(mapping));
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[{"name":"preferredOnly","kind":"BOOLEAN","default":["true"],"enum":["true","false"],"multiple_values":false}]}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(payload);
        JsonObject parameter = payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0).getAsJsonObject().getAsJsonObject("web_service").getAsJsonArray("parameters").get(0).getAsJsonObject();
        assertEquals(true, parameter.get("default").getAsBoolean());
        assertEquals(false, parameter.has("enum"));
        assertEquals(false, parameter.has("multiple_values"));
    }

    @Test
    void convertsExplicitNumericMappingsAndBounds() {
        Mapping count = mapping("count", "2", "1", "2");
        count.setRange("http://www.w3.org/2001/XMLSchema#integer");
        count.setMinValue("1");
        count.setMaxValue("10");
        assertEquals("INTEGER", MigrationExecution.parameterKind(count));
        Mapping threshold = mapping("threshold", "0.25", "0.25", "0.5");
        threshold.setRange("xsd:double");
        threshold.setMinValue("0");
        threshold.setMaxValue("1");
        String source = "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer{&count,threshold}";
        // count is a standard WFS field; use a custom name to retain it in the request.
        count.setVariable("custom_count");
        source = source.replace("count,threshold", "custom_count,threshold");
        JsonObject service = MigrationExecution.buildOgcService("WFS", source, List.of(mapping("outputFormat", "json"), count, threshold));
        JsonObject payload = JsonParser.parseString("{\"metadata\":{\"distributions\":[{}]}}").getAsJsonObject();
        payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0).getAsJsonObject().add("web_service", service);
        MigrationExecution.normalizeDraftParameters(payload);
        var parameters = service.getAsJsonArray("parameters");
        JsonObject first = parameters.get(0).getAsJsonObject();
        JsonObject second = parameters.get(1).getAsJsonObject();
        assertEquals("INTEGER", first.get("kind").getAsString());
        assertEquals(1, first.get("minimum").getAsInt());
        assertEquals(10, first.get("maximum").getAsInt());
        assertEquals(true, first.getAsJsonArray("default").get(0).getAsJsonPrimitive().isNumber());
        assertEquals(true, first.getAsJsonArray("enum").get(0).getAsJsonObject().get("value").getAsJsonPrimitive().isNumber());
        assertEquals("FLOAT", second.get("kind").getAsString());
        assertEquals(0.25, second.getAsJsonArray("default").get(0).getAsDouble());
        assertEquals(1.0, second.get("maximum").getAsDouble());
    }

    @Test
    void rejectsUnrepresentableNumericValuesAndPatterns() {
        for (String invalid : List.of("1.5", "9223372036854775808")) {
            JsonObject payload = JsonParser.parseString("{\"metadata\":{\"distributions\":[{\"web_service\":{\"parameters\":[{\"name\":\"n\",\"kind\":\"INTEGER\",\"default\":[\"" + invalid + "\"]}]}}]}}").getAsJsonObject();
            assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeDraftParameters(payload));
        }
        JsonObject patterned = JsonParser.parseString("{\"metadata\":{\"distributions\":[{\"web_service\":{\"parameters\":[{\"name\":\"n\",\"kind\":\"FLOAT\",\"pattern\":\"[0-9]+\"}]}}]}}").getAsJsonObject();
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeDraftParameters(patterned));
        JsonObject excessivePrecision = JsonParser.parseString("{\"metadata\":{\"distributions\":[{\"web_service\":{\"parameters\":[{\"name\":\"n\",\"kind\":\"FLOAT\",\"default\":[\"0.1234567890123456789\"]}]}}]}}").getAsJsonObject();
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeDraftParameters(excessivePrecision));
    }

    @Test
    void migratesWmsTemplateWithMappedServiceAndCompositeBbox() {
        String source = "https://example.org/ows{?service, version, request, layers}&bbox={minlatitude, minlongitude, maxlatitude, maxlongitude}";
        List<Mapping> mappings = List.of(mapping("service", "WMS"), mapping("request", "GetMap"),
                mapping("version", "1.3.0"), mapping("layers", "b", "a", "b"), mapping("minlatitude", "10"));
        assertEquals("WMS", MigrationExecution.detectOgcType(source, mappings));
        JsonObject service = MigrationExecution.buildOgcService("WMS", source, mappings);
        assertEquals("https://example.org/ows?service=WMS&request=GetCapabilities", service.get("capabilities_url").getAsString());
        assertEquals("b", service.get("default_layer").getAsString());
        assertEquals(2, service.getAsJsonArray("layers").size());
        assertEquals(0, service.getAsJsonArray("get_map_parameters").size());
    }

    @Test
    void migratesWmtsCapabilitiesAndTileLayer() {
        String source = "https://example.org/wmts{?service,request,layer,format,tilematrixset}";
        List<Mapping> mappings = List.of(mapping("service", "WMTS"), mapping("request", "GetCapabilities"),
                mapping("layer", "namespace:layer"), mapping("tilematrixset", "EPSG:900913"));
        JsonObject service = MigrationExecution.buildOgcService("WMTS", source, mappings);
        assertEquals("namespace:layer", service.get("default_layer").getAsString());
        assertEquals(0, service.getAsJsonArray("get_tile_parameters").size());
        assertEquals(false, service.getAsJsonArray("layers").get(0).getAsJsonObject().has("default_style"));
    }

    @Test
    void migratesWfsFixedFeatureTypeAndPreservesProviderQuery() {
        String source = "https://example.org/ows{?typeNames, outputFormat}&bbox={minlatitude, minlongitude, maxlatitude, maxlongitude}&service=WFS&version=2.0.0&request=GetFeature&typeNames=ns:features&srsName=EPSG:4326&tenant=one";
        List<Mapping> mappings = List.of(mapping("outputFormat", "json", "json", "csv"), mapping("minlatitude", "10"), mapping("minlongitude", "-20"), mapping("maxlatitude", "20"), mapping("maxlongitude", "-10"));
        JsonObject service = MigrationExecution.buildOgcService("WFS", source, mappings);
        assertEquals("https://example.org/ows?tenant=one", service.get("get_feature_template_url").getAsString());
        assertEquals("ns:features", service.get("default_feature_type").getAsString());
        assertEquals("2.0.0", service.get("version").getAsString());
        assertEquals("json", service.get("default_output_format").getAsString());
        JsonObject bbox = service.getAsJsonArray("parameters").get(0).getAsJsonObject();
        assertEquals("{{.minlatitude}},{{.minlongitude}},{{.maxlatitude}},{{.maxlongitude}}", bbox.get("template").getAsString());
        JsonObject format = service.getAsJsonArray("parameters").get(1).getAsJsonObject();
        assertEquals("outputFormat", format.get("name").getAsString());
        assertEquals("FORMAT", format.get("role").getAsString());
        assertEquals(2, format.getAsJsonArray("enum").size());
    }

    @Test
    void rejectsContradictoryOgcValues() {
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.detectOgcType(
                "https://example.org/ows?service=WMS", List.of(mapping("service", "WFS"))));
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS",
                "https://example.org/ows?typeName=layer&version=1.3.0", List.of(mapping("outputFormat", "json"))));
    }

    @Test
    void assumesWfsTwoOnlyWhenSourceVersionIsMissing() {
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject service = MigrationExecution.buildOgcService("WFS",
                    "https://example.org/ows?service=WFS&typeName=ns:layer", List.of(mapping("outputFormat", "json")));
            assertEquals("2.0.0", service.get("version").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("wfs_version_defaulted")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }

    @Test
    void normalizesWfsPatchVersionAndRecordsReview() {
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject service = MigrationExecution.buildOgcService("WFS",
                    "https://example.org/ows?service=WFS&version=2.0.2&typeName=ns:layer", List.of(mapping("outputFormat", "json")));
            assertEquals("2.0.0", service.get("version").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("wfs_version_normalized")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }

    @Test
    void resolvesGeologicalBoreholeCategoryWfsConfiguration() {
        String source = "https://data.geoscience.earth/api/wxsBorehole{?service, request, typenames, version, outputFormat}&bbox={minlatitude,minlongitude,maxlatitude,maxlongitude}";
        JsonObject service = MigrationExecution.buildOgcService("WFS", source, List.of(
                mapping("service", "WFS"), mapping("request", "GetFeature"),
                mapping("version", "2.0.2"), mapping("typenames", "epos-gsmlp:BoreholeView"),
                mapping("outputFormat", "json", "json"), mapping("minlatitude", "10"), mapping("minlongitude", "20"), mapping("maxlatitude", "30"), mapping("maxlongitude", "40")));
        assertEquals("2.0.0", service.get("version").getAsString());
        assertEquals("epos-gsmlp:BoreholeView", service.get("default_feature_type").getAsString());
        assertEquals("https://data.geoscience.earth/api/wxsBorehole", service.get("get_feature_template_url").getAsString());
    }

    @Test
    void importsGeologicalWfsWithComplexCqlOmittedForIngestion() {
        String source = "https://data.geoscience.earth/api/wfsGeologicUnit{?service,request,typenames,version,outputFormat}&CQL_FILTER=bbox({geometry_name},{minlongitude, minlatitude, maxlongitude, maxlatitude}){%20AND%20source}";
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject service = MigrationExecution.buildOgcService("WFS", source, List.of(
                    mapping("service", "WFS"), mapping("request", "GetFeature"),
                    mapping("version", "2.0.2"), mapping("typenames", "epos-gsmlp:GeologicUnitView"),
                    mapping("outputFormat", "json", "json"), mapping("geometry_name", "shape")));
            assertEquals("https://data.geoscience.earth/api/wfsGeologicUnit", service.get("get_feature_template_url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("ogc_filter_omitted")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }

    @Test
    void mapsQueryAliasesAndDoesNotExportUnreferencedMappings() {
        String source = "https://example.org/ows?service=WFS&version=2.0.0&request=GetFeature&typeName=ns:layer&custom={legacyName}";
        List<Mapping> mappings = List.of(mapping("outputFormat", "json"), mapping("legacyName", "value"), mapping("unused", "ignored"));
        JsonObject service = MigrationExecution.buildOgcService("WFS", source, mappings);
        var parameters = service.getAsJsonArray("parameters");
        assertEquals(2, parameters.size());
        assertEquals("custom", parameters.get(0).getAsJsonObject().get("name").getAsString());
        assertEquals("legacyName", parameters.get(0).getAsJsonObject().get("label").getAsString());
    }

    @Test
    void rejectsInvalidEndpointsAndRequiredCustomParametersWithoutDefaults() {
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WMTS", "not-a-url?service=WMTS", List.of(mapping("layer", "a"))));
        Mapping token = mapping("token", null);
        token.setRequired("true");
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WMS",
                "https://example.org/ows?service=WMS&layers=a{&token}", List.of(token)));
    }
    @Test
    void buildsCapabilitiesUrlFromLegacyMapTemplate() {
        String legacy = "https://geo.example.org/ows?service=WMS&version=1.3.0&request=GetMap{&layers,width}&bbox={minlat, maxlat}&token=public";
        assertEquals("https://geo.example.org/ows?version=1.3.0&token=public&service=WMS&request=GetCapabilities",
                MigrationExecution.normalizeCapabilitiesUrl(legacy, "WMS"));
        assertEquals("https://geo.example.org/tiles?service=WMTS&request=GetCapabilities",
                MigrationExecution.normalizeCapabilitiesUrl("https://geo.example.org/tiles{?layer,format}", "WMTS"));
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeCapabilitiesUrl("not-a-url", "WMS"));
    }

    @Test
    void normalizesCapabilitiesInExportAndRecordsChange() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"title":"Map","web_service":{
                  "type":"WMS",
                  "template_url":"https://geo.example.org/ows?service=WMS&request=GetMap{&layers}&bbox={minlat,maxlat}",
                  "capabilities_url":"https://geo.example.org/ows?service=WMS&request=GetMap{&layers}&bbox={minlat,maxlat}",
                  "parameters":[]}}]}}
                """).getAsJsonObject();
        MigrationExecution.beginMigrationDebug();
        try {
            MigrationExecution.normalizeDraftParameters(payload);
            JsonObject service = payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0)
                    .getAsJsonObject().getAsJsonObject("web_service");
            assertEquals("https://geo.example.org/ows?service=WMS&request=GetCapabilities", service.get("capabilities_url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("capabilities_url_normalized")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void recordsCategoryAndSchemeIdentitiesIncludingUnresolvedReferences() {
        MigrationExecution.beginMigrationDebug();
        try {
            LinkedEntity ref = new LinkedEntity().instanceId("category-id");
            Category category = new Category();
            category.setName("Same name");
            category.setInScheme(new LinkedEntity().instanceId("scheme-id"));
            MigrationExecution.recordSourceCategory(ref, category);
            MigrationExecution.recordSourceCategory(new LinkedEntity().instanceId("missing"), null);
            var events = MigrationExecution.endMigrationDebug();
            assertEquals("category-id", events.get(0).getAsJsonObject().get("source_id").getAsString());
            assertEquals("scheme-id", events.get(0).getAsJsonObject().get("scheme_id").getAsString());
            assertEquals("missing", events.get(1).getAsJsonObject().get("source_id").getAsString());
            assertEquals(false, events.get(1).getAsJsonObject().has("scheme_id"));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void recordsFallbackAndPreservesIncompleteWmsDistribution() {
        MigrationExecution.beginMigrationDebug();
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[
                  {"title":"bad WMS","web_service":{"type":"WMS","template_url":"https://example.org/?q=prefix{variable}"}},
                  {"title":"file","downloadable_file":{"url":"https://example.org/file"}}
                ]}}
                """).getAsJsonObject();
        try {
            assertEquals("Name", MigrationExecution.descriptionOrName("", "Name"));
            MigrationExecution.normalizeDraftParameters(payload, true);
            var remaining = payload.getAsJsonObject("metadata").getAsJsonArray("distributions");
            assertEquals(2, remaining.size());
            assertEquals("https://placeholder.invalid/distribution", remaining.get(0).getAsJsonObject().getAsJsonObject("downloadable_file").get("url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals("description_fallback", events.get(0).getAsJsonObject().get("action").getAsString());
            assertEquals("distribution_placeholder", events.get(2).getAsJsonObject().get("action").getAsString());
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void rejectsDatasetWhenEveryDistributionFailsNormalization() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"title":"bad","web_service":{
                  "type":"HTTP","template_url":"https://example.org/api{?invalid*}","parameters":[]
                }}]}}
                """).getAsJsonObject();
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeDraftParameters(payload));
        MigrationExecution.normalizeDraftParameters(payload, true);
        var fallback = payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0).getAsJsonObject();
        assertEquals("DOWNLOADABLE_FILE", fallback.get("type").getAsString());
        assertEquals("https://placeholder.invalid/distribution", fallback.getAsJsonObject("downloadable_file").get("url").getAsString());
    }
    @Test
    void retainsValidDistributionWhenHttpTemplateCannotBeConverted() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[
                  {"title":"invalid","web_service":{"type":"HTTP","template_url":"https://example.org/api{?invalid*}","parameters":[]}},
                  {"title":"file","downloadable_file":{"url":"https://example.org/file"}}
                ]}}
                """).getAsJsonObject();
        MigrationExecution.beginMigrationDebug();
        try {
            MigrationExecution.normalizeDraftParameters(payload, true);
            var remaining = payload.getAsJsonObject("metadata").getAsJsonArray("distributions");
            assertEquals(2, remaining.size());
            assertEquals("https://placeholder.invalid/distribution", remaining.get(0).getAsJsonObject().getAsJsonObject("downloadable_file").get("url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertTrue(events.toString().contains("Unsupported query template variable"));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void deduplicatesRepeatedQueryExpansionVariables() {
        JsonObject service = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api{?format_type,format_type}",
                 "parameters":[{"name":"format_type","kind":"STRING"}]}
                """).getAsJsonObject();
        MigrationExecution.beginMigrationDebug();
        try {
            MigrationExecution.normalizeQueryPlaceholders(service);
            assertEquals("https://example.org/api", service.get("template_url").getAsString());
            assertEquals("QUERY", service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("location").getAsString());
            assertTrue(MigrationExecution.endMigrationDebug().toString().contains("duplicate_query_variable_omitted"));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void rejectsCompositeQueryWithoutMappings() {
        JsonObject service = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api?fixed=1&bbox={minLon,minLat,maxLon,maxLat}&other=2","parameters":[]}
                """).getAsJsonObject();
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeQueryPlaceholders(service));
    }
    @Test
    void migratesCompositeQueriesWithAnyScalarChildren() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"type":"HTTP","template_url":"https://example.org/api?bbox={south,west,north,east}&filter=prefix-{name}%2F{year}","parameters":[
                {"name":"south","label":"South","kind":"STRING","location":"QUERY","position":0,"required":true,"read_only":false,"default":["1"],"role":"MIN_LAT"},
                {"name":"west","label":"West","kind":"STRING","location":"QUERY","position":1,"required":true,"read_only":false,"default":["2"],"role":"MIN_LON"},
                {"name":"north","label":"North","kind":"STRING","location":"QUERY","position":2,"required":true,"read_only":false,"default":["3"],"role":"MAX_LAT"},
                {"name":"east","label":"East","kind":"STRING","location":"QUERY","position":3,"required":true,"read_only":false,"default":["4"],"role":"MAX_LON"},
                {"name":"name","label":"Name","kind":"STRING","location":"QUERY","position":4,"required":false,"read_only":false},
                {"name":"year","label":"Year","kind":"STRING","location":"QUERY","position":5,"required":false,"read_only":false}
                ]}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(payload);
        JsonObject service = payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0).getAsJsonObject().getAsJsonObject("web_service");
        assertEquals("https://example.org/api", service.get("template_url").getAsString());
        JsonObject bbox = service.getAsJsonArray("parameters").get(0).getAsJsonObject();
        assertEquals("{{.south}},{{.west}},{{.north}},{{.east}}", bbox.get("template").getAsString());
        assertEquals("MIN_LAT", bbox.getAsJsonArray("parameters").get(0).getAsJsonObject().get("role").getAsString());
        assertEquals("FLOAT", bbox.getAsJsonArray("parameters").get(0).getAsJsonObject().get("kind").getAsString());
        JsonObject filter = service.getAsJsonArray("parameters").get(1).getAsJsonObject();
        assertEquals("prefix-{{.name}}/{{.year}}", filter.get("template").getAsString());
    }
    @Test
    void preservesCompositeQueryAfterUriExpansion() {
        Operation operation = new Operation();
        operation.setTemplate("https://example.org/api{?status}&bbox={south,west,north,east}");
        assertEquals("https://example.org/api?{&status}&bbox={south,west,north,east}", MigrationExecution.templateBase(operation));
    }
    @Test
    void sourceTemplateModelPreservesLiteralsAndExpressionOrder() {
        String source = "https://example.org/{id}{?format}&bbox={south,west,north,east}{&limit}&fixed=a%2Bb";
        SourceTemplateModel model = new SourceTemplateModel(source);
        assertEquals(4, model.expressions().size());
        assertEquals(List.of("id"), model.expressions().get(0).auditVariables());
        assertEquals("?", model.expressions().get(1).operator());
        assertEquals(List.of("south", "west", "north", "east"), model.expressions().get(2).auditVariables());
        assertEquals("https://example.org/{id}?{&format}&bbox={south,west,north,east}{&limit}&fixed=a%2Bb", model.forHttpExport());
        assertEquals("https://example.org/{id}&bbox={south,west,north,east}&fixed=a%2Bb", model.withoutQueryExpansions());
        SourceTemplateModel unknown = new SourceTemplateModel("https://example.org/{%20AND%20source}");
        assertEquals(null, unknown.expressions().get(0).auditVariables());
        assertEquals("https://example.org/{%20AND%20source}", unknown.forHttpExport());
        SourceTemplateModel structured = new SourceTemplateModel("https://example.org/api{?filter[id][in][],missing}");
        assertEquals(1, structured.expressions().size());
        assertEquals("filter[id][in][],missing", structured.expressions().get(0).body());
    }
    @Test
    void rejectsCompositeVariableAlsoUsedIndependently() {
        JsonObject service = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api?{&a}&pair={a,b}","parameters":[{"name":"a","location":"QUERY"},{"name":"b","location":"QUERY"}]}
                """).getAsJsonObject();
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeQueryPlaceholders(service));
    }
    @Test
    void fillsMissingDescriptionFromName() {
        assertEquals("Name", MigrationExecution.descriptionOrName(" ", "Name"));
        assertEquals("Description", MigrationExecution.descriptionOrName("Description", "Name"));
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.descriptionOrName("", ""));
    }
    @Test
    void preservesFixedQueryBeforeRfc6570Continuation() {
        JsonObject service = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api?pt=MODEL{&start, end}",
                 "parameters":[{"name":"start","location":"QUERY"},{"name":"end","location":"QUERY"}]}
                """).getAsJsonObject();
        MigrationExecution.normalizeQueryPlaceholders(service);
        assertEquals("https://example.org/api", service.get("template_url").getAsString());
        assertEquals("QUERY", service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("location").getAsString());
        JsonObject undefined = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/?pt=MODEL{&missing}","parameters":[]}
                """).getAsJsonObject();
        MigrationExecution.beginMigrationDebug();
        try {
            MigrationExecution.normalizeQueryPlaceholders(undefined);
            assertEquals("https://example.org/", undefined.get("template_url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("query_variable_omitted_optional")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void omitsUnmappedOptionalOgcExpansionButNotUnrepresentedWfsBbox() {
        String base = "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer";
        List<Mapping> mappings = List.of(mapping("outputFormat", "json"));
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject converted = MigrationExecution.buildOgcService("WFS", base + "{&unmapped}", mappings);
            assertEquals("https://example.org/ows", converted.get("get_feature_template_url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("query_variable_omitted_optional")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", base + "{&bbox}", mappings));
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.buildOgcService("WFS", base + "{&outputFormat,outputFormat}", mappings));
        JsonObject repeated = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api?{&a}{&a}","parameters":[{"name":"a","location":"QUERY"}]}
                """).getAsJsonObject();
        MigrationExecution.normalizeQueryPlaceholders(repeated);
        assertEquals("https://example.org/api", repeated.get("template_url").getAsString());
    }
    @Test
    void retainsStructuredQueryNamesWithExplicitMapping() {
        JsonObject service = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api{?filter[id][in][],missing}","parameters":[{"name":"filter[id][in][]","location":"QUERY"}]}
                """).getAsJsonObject();
        MigrationExecution.beginMigrationDebug();
        try {
            MigrationExecution.normalizeQueryPlaceholders(service);
            assertEquals("https://example.org/api", service.get("template_url").getAsString());
            assertEquals("filter[id][in][]", service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("name").getAsString());
            assertEquals("QUERY", service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("location").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("query_variable_omitted_optional")));
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void fixesLegacyPathDatesAndBlankEnumValues() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"name":"path","kind":"STRING","location":"PATH","required":false,"enum":["","valid"]},
                  {"name":"start","kind":"STRING","pattern":"YYYYMMDD","default":["19821001"]},
                  {"name":"publication_date","kind":"STRING","pattern":"YYYY-MM-DDThh:mm:ssZ","default":["2022-03-01T10:00:00Z"]}
                ]}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(payload);
        var parameters = payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0)
                .getAsJsonObject().getAsJsonObject("web_service").getAsJsonArray("parameters");
        assertEquals(true, parameters.get(0).getAsJsonObject().get("required").getAsBoolean());
        assertEquals(1, parameters.get(0).getAsJsonObject().getAsJsonArray("enum").size());
        for (int i = 1; i < 3; i++) {
            JsonObject parameter = parameters.get(i).getAsJsonObject();
            assertEquals(true, java.util.regex.Pattern.compile(parameter.get("pattern").getAsString())
                    .matcher(parameter.getAsJsonArray("default").get(0).getAsString()).find());
        }
    }
    @Test
    void movesQueryPlaceholdersToQueryParameters() {
        JsonObject service = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api?fixed=1&feature_layer={name}",
                 "parameters":[{"name":"name","location":"PATH"}]}
                """).getAsJsonObject();
        MigrationExecution.normalizeQueryPlaceholders(service);
        assertEquals("https://example.org/api", service.get("template_url").getAsString());
        assertEquals("feature_layer", service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("name").getAsString());
        assertEquals("QUERY", service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("location").getAsString());
    }
    @Test
    void normalizesWfsAndIncompleteRolesWithoutLosingParameters() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"type":"WFS","get_feature_template_url":"https://example.org/wfs?map=a%2Fb","default_output_format":"json","output_formats":["json"],"parameters":[{"name":"start","kind":"STRING","role":"START_DATE","pattern":"YYYYMMDD","default":["19821001"]}]}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(payload);
        JsonObject service = payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0).getAsJsonObject().getAsJsonObject("web_service");
        assertEquals("json", service.get("format").getAsString());
        assertEquals("https://example.org/wfs", service.get("get_feature_template_url").getAsString());
        assertEquals(false, service.getAsJsonArray("parameters").get(0).getAsJsonObject().has("role"));
        assertEquals("DATETIME", service.getAsJsonArray("parameters").get(0).getAsJsonObject().get("kind").getAsString());
        assertEquals("a/b", service.getAsJsonArray("parameters").get(1).getAsJsonObject().getAsJsonArray("default").get(0).getAsString());
    }
    @Test
    void addsMissingDefaultsToAllowedValues() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"name":"format","kind":"STRING","default":["script"],"enum":["json","csv"]},
                  {"name":"west","role":"MIN_LON","multiple_values":false,"default":["2"],"enum":["1"]}
                ]}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(payload);
        JsonObject expected = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"name":"format","kind":"STRING","default":["script"],"enum":[{"value":"json"},{"value":"csv"},{"value":"script"}]},
                  {"name":"west","role":"MIN_LON","kind":"FLOAT","multiple_values":false,"default":[2],"enum":[{"value":1},{"value":2}]}
                ]}}]}}
                """).getAsJsonObject();
        assertEquals(expected, payload);
    }
    @Test
    void normalizesLegacyKeywordsForGateway() {
        assertEquals(List.of("geologia attivita", "rock soil", "abc-123:test_ok"),
                MigrationExecution.splitKeywords("geologia/attività, rock & soil, abc-123:test_ok, !!!"));
    }
    @Test
    void normalizesDateDefaultsWithoutLosingExistingOffsets() {
        assertEquals("2010-01-01T00:00:00Z", MigrationExecution.dateTimeDefault("2010-01-01T00:00:00"));
        assertEquals("2010-10-01T00:00:00Z", MigrationExecution.dateTimeDefault("2010-10-01"));
        assertEquals("1982-10-01T00:00:00Z", MigrationExecution.dateTimeDefault("19821001"));
        assertEquals("2010-01-01T00:00:00Z", MigrationExecution.dateTimeDefault("2010"));
        assertEquals("2010-01-01T00:00:00+02:00", MigrationExecution.dateTimeDefault("2010-01-01T00:00:00+02:00"));
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.dateTimeDefault("invalid"));
    }
    @Test
    void convertsSupportedLegacyDateLayouts() {
        assertEquals("YYYY-MM-DD", MigrationExecution.dateTimeLayout("yyyy-MM-dd"));
        assertEquals("YYYY-MM-DDThh:mm:ssZ", MigrationExecution.dateTimeLayout("yyyy-MM-dd'T'HH:mm:ss'Z'"));
        assertEquals("YYYY-MM-DDThh:mm:ssZ", MigrationExecution.dateTimeLayout("YYYY-MM-DDTHH:MM:SSZ"));
        assertEquals("YYYY-MM-DDThh:mm:ss.000Z", MigrationExecution.dateTimeLayout("YYYY-MM-DDThh:mm:ss.SSSZ"));
        assertEquals("YYYYMMDD", MigrationExecution.dateTimeLayout("YYYYMMDD"));
        assertEquals("YYYY", MigrationExecution.dateTimeLayout("YYYY"));
        assertEquals("YYYY-MM-DD hh:mm", MigrationExecution.dateTimeLayout("YYYY-MM-DD HH:mm"));
        assertEquals("YYYY-MM-DDThh:mm:ss", MigrationExecution.dateTimeLayout("YYYY-MM-DDTHH:MM:SS"));
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.dateTimeLayout("yyyy-MM-dd'T'HH:mm:ssXXX"));
    }
    @Test
    void selectsWfsChoicesWithoutInventingDefaults() {
        Mapping mapping = new Mapping();
        mapping.setParamValue(List.of("layer-a", "layer-b", "layer-a"));
        mapping.setDefaultValue("layer-b");
        List<String> choices = MigrationExecution.mappingChoices(mapping, "feature_types");
        assertEquals(List.of("layer-a", "layer-b"), choices);
        assertEquals("layer-b", MigrationExecution.mappingDefault(mapping, choices, "feature_types"));
        mapping.setDefaultValue(null);
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.mappingDefault(mapping, choices, "feature_types"));
    }
    @Test
    void translatesLegacyParameterPropertiesAndEnumValues() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"kind":"STRING","property":"source","role":"FORMAT","read_only":true,"default":["json"],"enum":["json","xml"]}
                ]}},{"downloadable_file":{"url":"https://example.org"}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(payload);
        JsonObject expected = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"kind":"STRING","role":"FORMAT","read_only":true,"default":["json"],"enum":[{"value":"json"},{"value":"xml"}]}
                ]}},{"downloadable_file":{"url":"https://example.org"}}]}}
                """).getAsJsonObject();
        assertEquals(expected, payload);
    }

    @Test
    void keepsEditableFormatParameterWithoutGatewayFormatRole() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"name":"format","kind":"STRING","role":"FORMAT","read_only":false,"multiple_values":false,"default":["json"]}
                ]}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(payload);
        JsonObject parameter = payload.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0)
                .getAsJsonObject().getAsJsonObject("web_service").getAsJsonArray("parameters").get(0).getAsJsonObject();
        assertEquals(false, parameter.has("role"));
        assertEquals(false, parameter.get("read_only").getAsBoolean());
        assertEquals("json", parameter.getAsJsonArray("default").get(0).getAsString());
    }

    @Test
    void usesGatewayTypesForCoordinateAndDateRoles() {
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"name":"west","kind":"STRING","role":"MIN_LON","multiple_values":false,"default":["12.5"],"enum":["12.5"]},
                  {"name":"start","kind":"STRING","role":"START_DATE","multiple_values":false,"default":["2020-01-01T00:00:00Z"]}
                ]}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(payload);
        JsonObject expected = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"name":"west","kind":"FLOAT","role":"MIN_LON","multiple_values":false,"default":[12.5],"enum":[{"value":12.5}]},
                  {"name":"start","kind":"DATETIME","role":"START_DATE","default":"2020-01-01T00:00:00Z"}
                ]}}]}}
                """).getAsJsonObject();
        assertEquals(expected, payload);
    }

    @Test
    void validatesDynamicCoordinateConstraints() {
        JsonObject valid = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"name":"lon","kind":"STRING","role":"LONGITUDE","required":true,"read_only":false,"multiple_values":false,"explode":false}
                ]}}]}}
                """).getAsJsonObject();
        MigrationExecution.normalizeDraftParameters(valid);
        assertEquals("FLOAT", valid.getAsJsonObject("metadata").getAsJsonArray("distributions").get(0)
                .getAsJsonObject().getAsJsonObject("web_service").getAsJsonArray("parameters").get(0)
                .getAsJsonObject().get("kind").getAsString());
        JsonObject invalid = JsonParser.parseString("""
                {"metadata":{"distributions":[{"web_service":{"parameters":[
                  {"name":"lon","role":"LONGITUDE","required":false,"read_only":false,"multiple_values":false,"explode":false}
                ]}}]}}
                """).getAsJsonObject();
        assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeDraftParameters(invalid));
    }
}
