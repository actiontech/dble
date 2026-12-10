/*
 * Copyright (C) 2016-2020 ActionTech.
 * License: http://www.gnu.org/licenses/gpl.html GPL version 2 or higher.
 */

package com.actiontech.dble.services.manager.information.tables;

import com.actiontech.dble.backend.datasource.PhysicalDbGroup;
import com.actiontech.dble.cluster.zkprocess.entity.DbGroups;
import com.actiontech.dble.cluster.zkprocess.entity.dbGroups.DBGroup;
import com.actiontech.dble.cluster.zkprocess.parse.XmlProcessBase;
import com.actiontech.dble.config.ProblemReporter;
import com.actiontech.dble.config.loader.xml.XMLDbLoader;
import com.actiontech.dble.config.model.db.DbGroupConfig;
import com.actiontech.dble.config.model.db.DbInstanceConfig;
import com.actiontech.dble.config.util.ConfigException;
import com.actiontech.dble.config.util.ConfigUtil;
import org.junit.Assert;
import org.junit.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import javax.xml.parsers.DocumentBuilderFactory;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class DbleDbGroupDelayFieldsTest {

    @Test
    public void testConfigUtilDelayDatabaseHelpers() throws Exception {
        Assert.assertFalse(ConfigUtil.isValidDelayDatabase(null));
        Assert.assertFalse(ConfigUtil.isValidDelayDatabase(""));
        Assert.assertFalse(ConfigUtil.isValidDelayDatabase("  "));
        Assert.assertFalse(ConfigUtil.isValidDelayDatabase("null"));
        Assert.assertFalse(ConfigUtil.isValidDelayDatabase("NULL"));
        Assert.assertFalse(ConfigUtil.isValidDelayDatabase("'null'"));
        Assert.assertTrue(ConfigUtil.isValidDelayDatabase("mydb"));
        Assert.assertTrue(ConfigUtil.isValidDelayDatabase(" delay_db "));

        Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder().newDocument();
        List<String> warnings = new ArrayList<>();
        ProblemReporter reporter = new ProblemReporter() {
            @Override
            public void warn(String problem) {
                warnings.add(problem);
            }

            @Override
            public void error(String problem) {
            }

            @Override
            public void notice(String problem) {
            }
        };

        Element omitted = doc.createElement("dbGroup");
        omitted.setAttribute("name", "g1");
        Assert.assertNull(ConfigUtil.checkAndGetAttribute(omitted, "delayDatabase", null, reporter, ConfigUtil::isValidDelayDatabase));
        Assert.assertTrue(warnings.isEmpty());

        Element dirty = doc.createElement("dbGroup");
        dirty.setAttribute("name", "g2");
        dirty.setAttribute("delayDatabase", "null");
        Assert.assertNull(ConfigUtil.checkAndGetAttribute(dirty, "delayDatabase", null, reporter, ConfigUtil::isValidDelayDatabase));
        Assert.assertEquals(1, warnings.size());

        Element valid = doc.createElement("dbGroup");
        valid.setAttribute("name", "g3");
        valid.setAttribute("delayDatabase", "delay_db");
        Assert.assertEquals("delay_db", ConfigUtil.checkAndGetAttribute(valid, "delayDatabase", null, reporter, ConfigUtil::isValidDelayDatabase));
    }

    @Test
    public void testTransformRowToDBGroupOmitsNullDelayDatabaseInXml() throws Exception {
        DbleDbGroup table = new DbleDbGroup();
        LinkedHashMap<String, String> row = new LinkedHashMap<>();
        row.put(DbleDbGroup.COLUMN_NAME, "dbGroup1");
        row.put(DbleDbGroup.COLUMN_HEARTBEAT_STMT, "select user()");
        row.put(DbleDbGroup.COLUMN_HEARTBEAT_TIMEOUT, "0");
        row.put(DbleDbGroup.COLUMN_HEARTBEAT_RETRY, "1");
        row.put(DbleDbGroup.COLUMN_RW_SPLIT_MODE, "0");
        row.put(DbleDbGroup.COLUMN_DELAY_THRESHOLD, "-1");
        row.put(DbleDbGroup.DELAY_PERIOD_MILLIS, "-1");
        row.put(DbleDbGroup.DELAY_DATABASE, null);
        row.put(DbleDbGroup.COLUMN_DISABLE_HA, "false");

        DBGroup dbGroup = table.transformRowToDBGroup(row);
        Assert.assertNull(dbGroup.getDelayDatabase());
        Assert.assertEquals(Integer.valueOf(-1), dbGroup.getDelayPeriodMillis());

        DbGroups dbGroups = new DbGroups();
        dbGroups.setDbGroup(Collections.singletonList(dbGroup));

        XmlProcessBase xmlProcess = new XmlProcessBase();
        xmlProcess.addParseClass(DbGroups.class);
        xmlProcess.initJaxbClass();
        String xml = xmlProcess.baseParseToString(dbGroups, "db");
        Assert.assertNotNull(xml);
        Assert.assertFalse("null delayDatabase should be omitted from db.xml", xml.contains("delayDatabase"));

        row.put(DbleDbGroup.DELAY_DATABASE, "delay_db");
        DBGroup configured = table.transformRowToDBGroup(row);
        Assert.assertEquals("delay_db", configured.getDelayDatabase());
        dbGroups.setDbGroup(Collections.singletonList(configured));
        String configuredXml = xmlProcess.baseParseToString(dbGroups, "db");
        Assert.assertTrue(configuredXml.contains("delayDatabase=\"delay_db\""));
    }

    @Test
    public void testCheckRuleValidatesDelayFields() throws Exception {
        DbleDbGroup table = new DbleDbGroup();
        Method checkRule = DbleDbGroup.class.getDeclaredMethod("checkRule", LinkedHashMap.class);
        checkRule.setAccessible(true);

        LinkedHashMap<String, String> validRow = new LinkedHashMap<>();
        validRow.put(DbleDbGroup.DELAY_PERIOD_MILLIS, "-1");
        validRow.put(DbleDbGroup.DELAY_DATABASE, null);
        checkRule.invoke(table, validRow);

        validRow.put(DbleDbGroup.DELAY_PERIOD_MILLIS, "0");
        validRow.put(DbleDbGroup.DELAY_DATABASE, "delay_db");
        checkRule.invoke(table, validRow);

        assertCheckRuleFails(table, checkRule, DbleDbGroup.DELAY_PERIOD_MILLIS, null, DbleDbGroup.DELAY_PERIOD_MILLIS);
        assertCheckRuleFails(table, checkRule, DbleDbGroup.DELAY_PERIOD_MILLIS, "-2", DbleDbGroup.DELAY_PERIOD_MILLIS);
        assertCheckRuleFails(table, checkRule, DbleDbGroup.DELAY_DATABASE, "'null'", DbleDbGroup.DELAY_DATABASE);
        assertCheckRuleFails(table, checkRule, DbleDbGroup.DELAY_DATABASE, "null", DbleDbGroup.DELAY_DATABASE);
    }

    @Test
    public void testInitMapKeepsNullDelayDatabase() throws Exception {
        DbleDbGroup table = new DbleDbGroup();
        Method initMap = DbleDbGroup.class.getDeclaredMethod("initMap", DbGroupConfig.class);
        initMap.setAccessible(true);

        DbGroupConfig config = new DbGroupConfig("g1", null, new DbInstanceConfig[0], -1, false);
        config.setDelayPeriodMillis(-1);
        config.setHeartbeatSQL("select user()");
        @SuppressWarnings("unchecked")
        LinkedHashMap<String, String> map = (LinkedHashMap<String, String>) initMap.invoke(table, config);
        Assert.assertTrue(map.containsKey(DbleDbGroup.DELAY_DATABASE));
        Assert.assertNull(map.get(DbleDbGroup.DELAY_DATABASE));
        Assert.assertEquals("-1", map.get(DbleDbGroup.DELAY_PERIOD_MILLIS));
    }

    @Test
    public void testXmlDbLoaderOmittedDelayDatabaseAndEqualsBaseInfo() {
        XMLDbLoader loader1 = new XMLDbLoader("/config/db.xml", null);
        XMLDbLoader loader2 = new XMLDbLoader("/config/db.xml", null);
        Map<String, PhysicalDbGroup> groups1 = loader1.getDbGroups();
        Map<String, PhysicalDbGroup> groups2 = loader2.getDbGroups();

        PhysicalDbGroup group1 = groups1.get("localhost2");
        PhysicalDbGroup group2 = groups2.get("localhost2");
        Assert.assertNotNull(group1);
        Assert.assertNull(group1.getDbGroupConfig().getDelayDatabase());
        Assert.assertEquals(-1, group1.getDbGroupConfig().getDelayPeriodMillis());
        Assert.assertTrue(group1.equalsBaseInfo(group2));
    }

    private void assertCheckRuleFails(DbleDbGroup table, Method checkRule, String column, String value, String expectedMsgPart) {
        LinkedHashMap<String, String> row = new LinkedHashMap<>();
        row.put(column, value);
        try {
            checkRule.invoke(table, row);
            Assert.fail("Expected ConfigException for " + column + "=" + value);
        } catch (InvocationTargetException e) {
            Assert.assertTrue("Expected ConfigException, got " + e.getCause(), e.getCause() instanceof ConfigException);
            Assert.assertTrue("Unexpected message: " + e.getCause().getMessage(),
                    e.getCause().getMessage().contains(expectedMsgPart));
        } catch (IllegalAccessException e) {
            throw new AssertionError(e);
        }
    }
}
