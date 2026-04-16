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
 * This listens for job acceptance events (RMAppEventType.APP_ACCEPTED) and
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
     * Intercepts APP_ACCEPTED events to trigger capacity file checking
     */
    @Override
    public void handle(RMAppEvent event) {
        if (!enabled || agent == null) {
            return;
        }

        // Only process application accepted events (job scheduling)
        if (event.getType() != RMAppEventType.APP_ACCEPTED) {
            return;
        }

        try {
            if (event.getApplicationId() == null) {
                return;
            }

            LOG.info("Intercepted APP_ACCEPTED event for app: " + event.getApplicationId());
            
            // Trigger agent to check for and apply capacity weights
            agent.onApplicationAccepted(event.getApplicationId());

        } catch (Exception e) {
            LOG.error("Error handling APP_ACCEPTED event: " + e.getMessage(), e);
        }
    }
}
