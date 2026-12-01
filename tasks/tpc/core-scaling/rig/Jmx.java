import javax.management.*;
import javax.management.remote.*;

/** Runs ON the Cassandra node. Usage: java Jmx.java get <bean> <attr> | set <bean> <attr> <int|string> */
public class Jmx
{
    public static void main(String[] a) throws Exception
    {
        try (JMXConnector j = JMXConnectorFactory.connect(new JMXServiceURL("service:jmx:rmi:///jndi/rmi://127.0.0.1:7199/jmxrmi")))
        {
            MBeanServerConnection c = j.getMBeanServerConnection();
            ObjectName n = new ObjectName(a[1]);
            if (a[0].equals("set"))
            {
                String type = "";
                for (MBeanAttributeInfo i : c.getMBeanInfo(n).getAttributes())
                    if (i.getName().equals(a[2])) type = i.getType();
                Object v = type.equals("int") || type.equals("java.lang.Integer") ? (Object) Integer.valueOf(a[3]) : a[3];
                c.setAttribute(n, new Attribute(a[2], v));
            }
            System.out.println(c.getAttribute(n, a[2]));
        }
    }
}
