/*
 * Licensed to Crate.io GmbH ("Crate") under one or more contributor
 * license agreements.  See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership.  Crate licenses
 * this file to you under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.  You may
 * obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  See the
 * License for the specific language governing permissions and limitations
 * under the License.
 *
 * However, if you have executed another commercial license agreement
 * with Crate these terms will supersede the license and you may use the
 * software solely pursuant to the terms of the relevant commercial agreement.
 */

package io.crate.analysis.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;

import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.core.WhitespaceTokenizer;
import org.apache.lucene.tests.analysis.BaseTokenStreamTestCase;
import org.elasticsearch.Version;
import org.elasticsearch.analysis.common.CaseFoldingTokenFilterFactory;
import org.elasticsearch.analysis.common.CommonAnalysisPlugin;
import org.elasticsearch.analysis.common.ThaiCharFilterFactory;
import org.elasticsearch.analysis.common.ThaiNormalizationFilterFactory;
import org.elasticsearch.analysis.common.ThaiRepeatFilterFactory;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.analysis.CharFilterFactory;
import org.elasticsearch.index.analysis.TokenFilterFactory;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;
import org.junit.Test;

public class CaseFoldingAndThaiFiltersTest extends ESTestCase {

    private TestAnalysis analysis;

    @Before
    public void setupAnalysis() throws IOException {
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
            .put("index.analysis.filter.my_case_folding.type", "case_folding")
            .put("index.analysis.filter.my_thai_normalization.type", "thai_normalization")
            .put("index.analysis.filter.my_thai_repeat.type", "thai_repeat")
            .put("index.analysis.char_filter.my_thai.type", "thai")
            .build();
        analysis = createTestAnalysis(new Index("test", "_na_"), settings, new CommonAnalysisPlugin());
    }

    private static Tokenizer whitespaceTokenizer(Reader reader) {
        Tokenizer tokenizer = new WhitespaceTokenizer();
        tokenizer.setReader(reader);
        return tokenizer;
    }

    @Test
    public void test_case_folding_filter() throws IOException {
        TokenFilterFactory factory = analysis.tokenFilter.get("my_case_folding");
        assertThat(factory).isExactlyInstanceOf(CaseFoldingTokenFilterFactory.class);
        // Unlike lowercase, case folding also maps the final sigma (ς) to σ
        BaseTokenStreamTestCase.assertTokenStreamContents(
            factory.create(whitespaceTokenizer(new StringReader("ΟΔΥΣΣΕΥΣ Οδυσσεύς"))),
            new String[] {"οδυσσευσ", "οδυσσεύσ"});
    }

    @Test
    public void test_thai_normalization_filter() throws IOException {
        TokenFilterFactory factory = analysis.tokenFilter.get("my_thai_normalization");
        assertThat(factory).isExactlyInstanceOf(ThaiNormalizationFilterFactory.class);
        // Double Sara E (เเ) is replaced with Sara Ae (แ)
        BaseTokenStreamTestCase.assertTokenStreamContents(
            factory.create(whitespaceTokenizer(new StringReader("เเม่"))),
            new String[] {"แม่"});
    }

    @Test
    public void test_thai_repeat_filter() throws IOException {
        TokenFilterFactory factory = analysis.tokenFilter.get("my_thai_repeat");
        assertThat(factory).isExactlyInstanceOf(ThaiRepeatFilterFactory.class);
        // Maiyamok (ๆ) repeats the preceding word, both as standalone token and as trailing character
        BaseTokenStreamTestCase.assertTokenStreamContents(
            factory.create(whitespaceTokenizer(new StringReader("เด็ก ๆ เด็กๆ"))),
            new String[] {"เด็ก", "เด็ก", "เด็ก", "เด็ก"});
    }

    @Test
    public void test_thai_char_filter() throws IOException {
        CharFilterFactory factory = analysis.charFilter.get("my_thai");
        assertThat(factory).isExactlyInstanceOf(ThaiCharFilterFactory.class);
        // Double Sara E (เเ) is replaced with Sara Ae (แ) and zero-width spaces are removed
        Reader reader = factory.create(new StringReader("เเม่ ab​cd"));
        BaseTokenStreamTestCase.assertTokenStreamContents(
            whitespaceTokenizer(reader),
            new String[] {"แม่", "abcd"});
    }
}
