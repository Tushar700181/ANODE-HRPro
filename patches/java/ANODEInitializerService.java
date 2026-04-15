package org.apache.hadoop.yarn.server.resourcemanager;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.service.AbstractService;

/**
 * ANODE Initializer Service
 * 
 * This service is loaded by ResourceManager during startup and initializes
 * the ANODE agent components. It registers the event handler that intercepts
 * job submission events.
 * 
 * To enable, add to yarn-site.xml:
 *   <property>
 *     <name>yarn.resourcemanager.scheduler.monitor.policies</name>
 *     <value>org.apache.hadoop.yarn.server.resourcemanager.ANODEInitializerService</value>
 *   </property>
 * 
 * Or manually register in ResourceManager code.
 */
public class ANODEInitializerService extends AbstractService {

    private static final Log LOG = LogFactory.getLog(ANODEInitializerService.class);
    private static final String SERVICE_NAME = "ANODEInitializerService";
    
    private ResourceManager rm;
    private Configuration conf;
    private ANODEResourceManagerAgent agent;
    private ANODEEventHandler eventHandler;

    public ANODEInitializerService(ResourceManager rm) {
        super(SERVICE_NAME);
        this.rm = rm;
    }

    @Override
    public void serviceInit(Configuration conf) throws Exception {
        this.conf = conf;

        boolean enabled = conf.getBoolean("anode.agent.enabled", true);
        if (!enabled) {
            LOG.info("ANODE Agent is disabled in configuration");
            super.serviceInit(conf);
            return;
        }

        LOG.info("Initializing ANODE Agent Service");

        try {
            // Create the agent
            agent = new ANODEResourceManagerAgent(rm, conf);

            // Create the event handler
            eventHandler = new ANODEEventHandler(conf);
            eventHandler.setAgent(agent);

            // Register the event handler with ResourceManager's dispatcher
            // This is typically done by the ResourceManager's AppManager
            // You may need to manually register this depending on your setup
            LOG.info("ANODE Event Handler created and ready for registration");

        } catch (Exception e) {
            LOG.error("Error initializing ANODE Service: " + e.getMessage(), e);
            throw e;
        }

        super.serviceInit(conf);
    }

    @Override
    public void serviceStart() throws Exception {
        LOG.info("Starting ANODE Agent Service");
        super.serviceStart();
    }

    @Override
    public void serviceStop() throws Exception {
        LOG.info("Stopping ANODE Agent Service");
        super.serviceStop();
    }

    /**
     * Get the event handler (used for manual registration)
     */
    public ANODEEventHandler getEventHandler() {
        return eventHandler;
    }

    /**
     * Get the agent (used for direct access)
     */
    public ANODEResourceManagerAgent getAgent() {
        return agent;
    }
}
