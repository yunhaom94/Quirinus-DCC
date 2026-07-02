// See https://aka.ms/new-console-template for more information
using System;
using System.Diagnostics;
using System.Threading;
using Minerva.DB_Server.Network.Protos;
using Minerva.DB_Server.Storage;
using Minerva.DB_Server.TwoPLModule;
using Minerva.DB_Server.OCCModule;



namespace Minerva.DB_Server;

class Program
{
    static void Main(string[] args)
    {

        // Process proc = Process.GetCurrentProcess();
        // long affinityMask = 0xFF; 
        // proc.ProcessorAffinity = (IntPtr)affinityMask;
        ThreadPool.SetMinThreads(64, 64);   
        ThreadPool.SetMaxThreads(1000, 1000);


        string MinervaConfigPath, NodeConfigPath, LoggerConfig;
        try
        {
            MinervaConfigPath = args[0];
            NodeConfigPath = args[1];
            LoggerConfig = args[2];
        } catch (Exception)
        {
            Console.WriteLine("Usage: DB-Server <MinervaConfigPath> <NodeConfigPath> <LoggerConfigPath>");
            return;
        }


        LoggerManager.ConfigureLogger(LoggerConfig);
        MinervaConfig config = MinervaConfig.ParseConfigJson(MinervaConfigPath);
        NodeInfo[] nodes = NodeInfo.ParseConfigJson(NodeConfigPath);

        // Select protocol based on config
        if (config.ProtocolType == ProtocolType.TwoPL)
        {
            Console.WriteLine("Starting 2PL protocol...");
            RunTwoPL(config, nodes);
        }
        else if (config.ProtocolType == ProtocolType.OCC)
        {
            Console.WriteLine("Starting OCC protocol...");
            RunOCC(config, nodes);
        }
        // else if (config.ProtocolType == ProtocolType.OceanVista)
        // {
        //     Console.WriteLine("Starting Ocean Vista protocol...");
        //     RunOceanVista(config, nodes);
        // }
        else
        {
            Console.WriteLine("Starting Minerva protocol...");
            RunMinerva(config, nodes);
        }
    }

    static void RunMinerva(MinervaConfig config, NodeInfo[] nodes)
    {
        MinervaService service = new(config, nodes);
        service.Init();

        Console.CancelKeyPress += delegate(object sender, ConsoleCancelEventArgs e)
        {
            service.StopInterface();
        };

        service.StartInterface(InterfaceType.TCP);
        service.Dispose();
    }

    static void RunOCC(MinervaConfig config, NodeInfo[] nodes)
    {
        // OCC uses a commit-round-trip model. Under closed-loop benchmark load, the thread pool
        // must be able to handle concurrent commit handlers without starvation. Raise the floor
        // and ceiling to match the 2PL configuration.
        ThreadPool.SetMaxThreads(8192, 8192);
        ThreadPool.SetMinThreads(4096, 4096);

        OCCService service = new(config, nodes);
        service.Init();

        Console.CancelKeyPress += delegate(object sender, ConsoleCancelEventArgs e)
        {
            service.StopInterface();
        };

        service.StartInterface(InterfaceType.TCP);
        service.Dispose();
    }

    static void RunTwoPL(MinervaConfig config, NodeInfo[] nodes)
    {
        // 2PL uses a sync-over-async lock-acquire model (AcquireLockWithRetry blocks one
        // ThreadPool thread per in-flight transaction — the deferred P1-1 limitation). Under a
        // closed-loop benchmark (hundreds of clients per node) hundreds of threads block at once,
        // and the inbound LockReply continuations that would unblock them run on the same pool.
        // The default min of 64 + the CLR's ~1-2 threads/sec injection throttle starves those
        // continuations, so every lock hits the 30s non-responder timeout. Raise the floor so the
        // pool can provision enough threads to absorb the blocked handlers AND keep processing
        // inter-node replies. (SetMinThreads does not eagerly create threads — only on demand,
        // without the injection delay.) Minerva is async and keeps the global 64/1000 default.
        ThreadPool.SetMaxThreads(8192, 8192);
        ThreadPool.SetMinThreads(4096, 4096);

        TwoPLService service = new(config, nodes);
        service.Init();

        Console.CancelKeyPress += delegate(object sender, ConsoleCancelEventArgs e)
        {
            service.StopInterface();
        };

        service.StartInterface(InterfaceType.TCP);
        service.Dispose();
    }

}