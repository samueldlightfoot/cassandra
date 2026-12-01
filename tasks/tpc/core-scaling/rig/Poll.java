import java.io.*;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
import javax.management.*;
import javax.management.remote.*;

/**
 * Runs ON the Cassandra node, pinned to housekeeping CPUs. Samples JMX counters and /proc once per second into a
 * TSV whose first column is this node's wall clock (ms). One long-lived JVM, so probes cost no JVM start-ups.
 * Usage: java Poll.java <pid> <spec> <out.tsv>
 * spec lines: label TAB objectNamePattern TAB attribute   (values of every matching bean are summed; missing = 0)
 */
public class Poll
{
    record Col(String label, ObjectName pattern, String attr) {}

    public static void main(String[] a) throws Exception
    {
        int pid = Integer.parseInt(a[0]);
        List<Col> cols = new ArrayList<>();
        for (String l : Files.readAllLines(Path.of(a[1])))
        {
            if (l.isBlank() || l.startsWith("#")) continue;
            String[] f = l.split("\t");
            cols.add(new Col(f[0], new ObjectName(f[1]), f[2]));
        }
        MBeanServerConnection c = null;
        for (int i = 0; i < 60 && c == null; i++)
        {
            try { c = JMXConnectorFactory.connect(new JMXServiceURL("service:jmx:rmi:///jndi/rmi://127.0.0.1:7199/jmxrmi")).getMBeanServerConnection(); }
            catch (IOException e) { Thread.sleep(1000); }
        }
        if (c == null) throw new IOException("no JMX on 7199");
        try (PrintWriter w = new PrintWriter(new BufferedWriter(new FileWriter(a[2])), true))
        {
            StringBuilder h = new StringBuilder("ts_ms\tjvm_ticks\tctxsw");
            for (Col col : cols) h.append('\t').append(col.label);
            w.println(h);
            long next = System.currentTimeMillis() / 1000 * 1000 + 1000;
            // Pattern queries scan every MBean in Cassandra's JVM; resolve names every 10 s, read attributes every second.
            List<Set<ObjectName>> names = new ArrayList<>();
            int tick = 0;
            while (Files.exists(Path.of("/proc/" + pid)))
            {
                long now = System.currentTimeMillis();
                if (now < next) { Thread.sleep(next - now); continue; }
                next += 1000;
                if (tick++ % 10 == 0)
                {
                    names.clear();
                    for (Col col : cols)
                    {
                        try { names.add(c.queryNames(col.pattern, null)); }
                        catch (Exception e) { names.add(Set.of()); }
                    }
                }
                StringBuilder r = new StringBuilder().append(System.currentTimeMillis());
                r.append('\t').append(ticks(pid)).append('\t').append(ctxsw(pid));
                for (int i = 0; i < cols.size(); i++)
                {
                    Col col = cols.get(i);
                    double sum = 0;
                    try
                    {
                        for (ObjectName n : names.get(i))
                        {
                            Object v = c.getAttribute(n, col.attr);
                            if (v instanceof Number num) sum += num.doubleValue();
                            else if (v != null) sum += Double.parseDouble(v.toString().trim());
                        }
                    }
                    catch (Exception e) { sum = Double.NaN; }
                    r.append('\t').append(sum == Math.rint(sum) ? Long.toString((long) sum) : Double.toString(sum));
                }
                w.println(r);
            }
        }
    }

    // utime + stime of the whole process, in clock ticks (fields 14, 15 of /proc/<pid>/stat)
    static long ticks(int pid) throws IOException
    {
        String s = Files.readString(Path.of("/proc/" + pid + "/stat"));
        String[] f = s.substring(s.lastIndexOf(')') + 2).split(" ");
        return Long.parseLong(f[11]) + Long.parseLong(f[12]);
    }

    // voluntary + involuntary context switches summed over every thread
    static long ctxsw(int pid)
    {
        long t = 0;
        File[] tasks = new File("/proc/" + pid + "/task").listFiles();
        if (tasks == null) return -1;
        for (File task : tasks)
        {
            try
            {
                for (String l : Files.readAllLines(task.toPath().resolve("status")))
                    if (l.contains("ctxt_switches:"))
                        t += Long.parseLong(l.substring(l.indexOf(':') + 1).trim());
            }
            catch (IOException | NumberFormatException e) { /* thread exited */ }
        }
        return t;
    }
}
