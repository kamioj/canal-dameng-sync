package com.tddq.sync.sync.incremental.quota;

import org.junit.Assert;
import org.junit.Test;

public class MysqlReadQuotaControllerTest {
    @Test
    public void shouldKeepStaticQuotaWhenDynamicDisabled() {
        MysqlReadQuotaController controller = new MysqlReadQuotaController(2, 10, false);
        controller.onFullLoadChanged(false, 10_000);
        Assert.assertEquals(2, controller.currentSourceReadQuota());
    }

    @Test
    public void shouldIncreaseQuotaWhenBacklogHighAndNoFullRunning() {
        MysqlReadQuotaController controller = new MysqlReadQuotaController(2, 5, true);
        controller.onFullLoadChanged(false, 5_000);
        Assert.assertEquals(5, controller.currentSourceReadQuota());
    }

    @Test
    public void shouldKeepBaseQuotaWhenFullRunning() {
        MysqlReadQuotaController controller = new MysqlReadQuotaController(2, 5, true);
        controller.onFullLoadChanged(true, 5_000);
        Assert.assertEquals(2, controller.currentSourceReadQuota());
    }
}
