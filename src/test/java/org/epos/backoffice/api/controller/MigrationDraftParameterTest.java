package org.epos.backoffice.api.util;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;
import org.epos.eposdatamodel.Mapping;
import org.epos.eposdatamodel.Category;
import org.epos.eposdatamodel.LinkedEntity;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
    void omitsComplexFilterAndRecordsOriginalForReview() {
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject wfs = MigrationExecution.buildOgcService("WFS",
                    "https://example.org/ows?service=WFS&version=2.0.0&typeName=layer&filter=bbox({minx},{maxx})&tenant=one",
                    List.of(mapping("outputFormat", "json")));
            assertEquals("https://example.org/ows?tenant=one", wfs.get("get_feature_template_url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("ogc_filter_review")
                            && event.getAsJsonObject().get("detail").getAsString().contains("bbox({minx},{maxx})")));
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
        String source = "https://example.org/ows{?typeNames, outputFormat}&bbox={minlatitude, minlongitude, maxlatitude, maxlongitude}&service=WFS&version=2.0.0&request=GetFeature&typeNames=ns:features&srsName=EPSG:4326&bbox={minlatitude, minlongitude, maxlatitude, maxlongitude}&tenant=one";
        List<Mapping> mappings = List.of(mapping("outputFormat", "json", "json", "csv"), mapping("minlatitude", "10"));
        JsonObject service = MigrationExecution.buildOgcService("WFS", source, mappings);
        assertEquals("https://example.org/ows?tenant=one", service.get("get_feature_template_url").getAsString());
        assertEquals("ns:features", service.get("default_feature_type").getAsString());
        assertEquals("2.0.0", service.get("version").getAsString());
        assertEquals("json", service.get("default_output_format").getAsString());
        JsonObject format = service.getAsJsonArray("parameters").get(0).getAsJsonObject();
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
                mapping("outputFormat", "json", "json")));
        assertEquals("2.0.0", service.get("version").getAsString());
        assertEquals("epos-gsmlp:BoreholeView", service.get("default_feature_type").getAsString());
        assertEquals("https://data.geoscience.earth/api/wxsBorehole", service.get("get_feature_template_url").getAsString());
    }

    @Test
    void importsGeologicalWfsWithComplexCqlMarkedForReview() {
        String source = "https://data.geoscience.earth/api/wfsGeologicUnit{?service,request,typenames,version,outputFormat}&CQL_FILTER=bbox({geometry_name},{minlongitude, minlatitude, maxlongitude, maxlatitude}){%20AND%20source}";
        MigrationExecution.beginMigrationDebug();
        try {
            JsonObject service = MigrationExecution.buildOgcService("WFS", source, List.of(
                    mapping("service", "WFS"), mapping("request", "GetFeature"),
                    mapping("version", "2.0.2"), mapping("typenames", "epos-gsmlp:GeologicUnitView"),
                    mapping("outputFormat", "json", "json"), mapping("geometry_name", "shape")));
            assertEquals("2.0.0", service.get("version").getAsString());
            assertEquals("https://data.geoscience.earth/api/wfsGeologicUnit", service.get("get_feature_template_url").getAsString());
            var events = MigrationExecution.endMigrationDebug();
            assertEquals(true, java.util.stream.StreamSupport.stream(events.spliterator(), false)
                    .anyMatch(event -> event.getAsJsonObject().get("action").getAsString().equals("ogc_filter_review")));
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
    void recordsFallbackAndRejectsIncompleteWmsDistributionForReview() {
        MigrationExecution.beginMigrationDebug();
        JsonObject payload = JsonParser.parseString("""
                {"metadata":{"distributions":[
                  {"title":"bad WMS","web_service":{"type":"WMS","template_url":"https://example.org/?q=prefix{variable}"}},
                  {"title":"file","downloadable_file":{"url":"https://example.org/file"}}
                ]}}
                """).getAsJsonObject();
        try {
            assertEquals("Name", MigrationExecution.descriptionOrName("", "Name"));
            assertThrows(IllegalArgumentException.class, () -> MigrationExecution.normalizeDraftParameters(payload));
            var events = MigrationExecution.endMigrationDebug();
            assertEquals("description_fallback", events.get(0).getAsJsonObject().get("action").getAsString());
            assertEquals("distribution_review_required", events.get(2).getAsJsonObject().get("action").getAsString());
        } finally {
            MigrationExecution.endMigrationDebug();
        }
    }
    @Test
    void removesCompositeQueryPlaceholderAndKeepsFixedParameters() {
        JsonObject service = JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://example.org/api?fixed=1&bbox={minLon,minLat,maxLon,maxLat}&other=2","parameters":[]}
                """).getAsJsonObject();
        MigrationExecution.normalizeQueryPlaceholders(service);
        assertEquals("https://example.org/api", service.get("template_url").getAsString());
        assertEquals(2, service.getAsJsonArray("parameters").size());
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
        MigrationExecution.normalizeQueryPlaceholders(undefined);
        assertEquals("https://example.org/", undefined.get("template_url").getAsString());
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
