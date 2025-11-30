package edu.supmti.hadoop; // Ajout structurel nécessaire pour la compilation dans le chemin du projet

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;

public class HadoopFileStatus {
    public static void main(String[] args) {
        // TODO Auto-generated method stub
        Configuration conf = new Configuration();
        FileSystem fs;
        try {
            fs = FileSystem.get(conf);
            Path filepath = new Path("/user/root/input", "purchases.txt"); // Corrigé : point-virgule manquant
            
            if (!fs.exists(filepath)) {
                System.out.println("File does not exists");
                System.exit(1); // Corrigé : System.exist est remplacé par System.exit
            }
            
            FileStatus infos = fs.getFileStatus(filepath);

            System.out.println(Long.toString(infos.getLen()) + " bytes");
            System.out.println("File Name: " + filepath.getName());
            
            // Corrigé : utilisation de 'infos' au lieu de 'status' et ajout des points-virgules
            System.out.println("File Size: " + infos.getLen());
            System.out.println("File owner: " + infos.getOwner());
            System.out.println("File permission: " + infos.getPermission());
            System.out.println("File Replication: " + infos.getReplication());
            System.out.println("File Block Size: " + infos.getBlockSize());
            
            // Corrigé : utilisation de 'infos' au lieu de 'status'
            BlockLocation[] blockLocations = fs.getFileBlockLocations(infos, 0,
                    infos.getLen());
            
            for (BlockLocation blockLocation : blockLocations) {
                String[] hosts = blockLocation.getHosts();
                System.out.println("Block offset: " + blockLocation.getOffset());
                System.out.println("Block length: " + blockLocation.getLength());
                System.out.print("Block hosts: ");
                for (String host : hosts) {
                    System.out.print(host + " ");
                }
                System.out.println();
            }
            
            // Corrigé : parenthèse fermante manquante
            fs.rename(filepath, new Path("/user/root/input", "achats.txt"));
            
        } catch (IOException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }
    }
}
