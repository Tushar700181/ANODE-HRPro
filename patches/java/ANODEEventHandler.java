package org.apache.hadoop.yarn.server.resourcemanager;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.yarn.event.EventHandler;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMApp;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMAppEvent;
import org.apache.hadoop.yarn.server.resourcemanager.rmapp.RMAppEventType;

/**
 * Event handler that integrates the ANODE agent into the ResourceManager event loop
 * 
 * This listens for job submission events (RMAppEventType.APP_SUBMITTED) and
 * triggers the agent to check for learned capacities and apply them.
 */
public class ANODEEventHandler implements EventHandler<RMAppEvent> {

    private static final Log LOG = LogFactory.getLog(ANODEEventHandler.class);
    private ANODEResourceManagerAgent agent;
    private boolean enabled;

    public ANODEEventHandler(Configuration conf) {
        this.enabled = conf.getBoolean("anode.agent.enabled", true);
        LOG.info("ANODE Event Handler initialized, enabled=" + enabled);
    }

    /**
     * Set the agent reference (called after agent is created)
     */
    public void setAgent(ANODEResourceManagerAgent agent) {
        this.agent = agent;
    }

    /**
     * Handle RMAppEvent events
     * Intercepts APP_SUBMITTED events to trigger capacity file checking
     */
    @Override
    public void handle(RMAppEvent event) {
        if (!enabled || agent == null) {
            return;
        }

        // Only process application submitted events
        if (event.getType() != RMAppEventType.APP_SUBMITTED) {
            return;
        }

        try {
            RMApp app = (RMApp) event.getSource();
            if (app == null) {
                return;
            }

            LOG.info("Intercepted APP_SUBMITTED event for app: " + app.getApplicationId());
            
            // Trigger agent to check for and apply capacity weights
            agent.onApplicationSubmitted(app);

        } catch (Exception e) {
            LOG.error("Error handling APP_SUBMITTED event: " + e.getMessage(), e);
        }
    }
}
