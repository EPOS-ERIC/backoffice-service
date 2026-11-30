package org.epos.backoffice.bean;

import com.google.gson.JsonArray;
import com.google.gson.annotations.SerializedName;
import java.util.List;

/** Geographic configuration shapes accepted by the Gateway's dataset draft API. */
public final class OgcWebServiceDraft {
    private OgcWebServiceDraft() {}

    public static final class Layer {
        public String name;
        @SerializedName("default_style") public String defaultStyle;
        public List<String> styles;
    }

    public static final class Wms {
        public final String type = "WMS";
        @SerializedName("capabilities_url") public String capabilitiesUrl;
        @SerializedName("default_layer") public String defaultLayer;
        public List<Layer> layers;
        @SerializedName("transparency_editable") public boolean transparencyEditable;
        @SerializedName("default_transparency") public boolean defaultTransparency;
        @SerializedName("get_map_parameters") public JsonArray getMapParameters;
        @SerializedName("get_feature_info_parameters") public JsonArray getFeatureInfoParameters = new JsonArray();
    }

    public static final class Wmts {
        public final String type = "WMTS";
        @SerializedName("capabilities_url") public String capabilitiesUrl;
        @SerializedName("default_layer") public String defaultLayer;
        public List<Layer> layers;
        @SerializedName("get_tile_parameters") public JsonArray getTileParameters;
        @SerializedName("get_feature_info_parameters") public JsonArray getFeatureInfoParameters = new JsonArray();
    }

    public static final class Wfs {
        public final String type = "WFS";
        @SerializedName("get_feature_template_url") public String getFeatureTemplateUrl;
        public String version;
        @SerializedName("feature_types") public List<String> featureTypes;
        @SerializedName("default_feature_type") public String defaultFeatureType;
        @SerializedName("output_formats") public List<String> outputFormats;
        @SerializedName("default_output_format") public String defaultOutputFormat;
        @SerializedName("result_limit") public Long resultLimit;
        @SerializedName("result_limit_editable") public boolean resultLimitEditable;
        public JsonArray parameters;
    }
}
