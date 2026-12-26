import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
public class FoodDeliveryAnalysis {

    public static class DeliveryMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            if (key.get() == 0) {
                return;
            }
List<String> columns = parseCSV(value.toString());

            if (columns.size() < 23) {
                return;
            }

            try {
                String deliveryTime = columns.get(8).trim();
                String satisfaction = columns.get(22).trim();
                double time = Double.parseDouble(deliveryTime);

                if (!satisfaction.isEmpty() && time >= 0) {
                    context.write(
                        new Text(satisfaction),
                        new Text("1," + time)
                    );
                }
            } catch (NumberFormatException e) {
                return;
            }
        }
    }

    public static class DeliveryReducer
            extends Reducer<Text, Text, Text, Text> {

        public void reduce(Text key, Iterable<Text> values,
                           Context context)
                throws IOException, InterruptedException {
            double totalTime = 0;
            int count = 0;

            for (Text value : values) {

                String[] parts = value.toString().split(",");

                count += Integer.parseInt(parts[0]);
                totalTime += Double.parseDouble(parts[1]);
            }
            if (count > 0) {

                double average = totalTime / count;

                context.write(
                    key,
                    new Text("Orders: " + count
                    + " | Average Delivery Time: "
                    + String.format("%.2f", average) + " minutes")
                );
            }
        }
    }
    public static List<String> parseCSV(String line) {

        List<String> result = new ArrayList<String>();
        StringBuilder field = new StringBuilder();
        boolean insideQuotes = false;

        for (int i = 0; i < line.length(); i++) {

            char c = line.charAt(i);

            if (c == '"') {

                if (insideQuotes && i + 1 < line.length()
                        && line.charAt(i + 1) == '"') {
                    field.append('"');
                    i++;

                } else {
                    insideQuotes = !insideQuotes;
                }

            } else if (c == ',' && !insideQuotes) {

                result.add(field.toString());
                field.setLength(0);
            } else {
                field.append(c);
            }
        }

        result.add(field.toString());

        return result;
    }

    public static void main(String[] args) throws Exception {

        Configuration conf = new Configuration();

        Job job = Job.getInstance(conf,
                "Food Delivery Performance Analysis");
        job.setJarByClass(FoodDeliveryAnalysis.class);

        job.setMapperClass(DeliveryMapper.class);
        job.setReducerClass(DeliveryReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
