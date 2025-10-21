#include <iostream>  
#include <iomanip>   
#include <vector>    
#include <algorithm> 
#include <mpi.h>

int main(int argc, char** argv) {
    int mynode, totalnodes;
    MPI_Status status;


    MPI_Init(&argc, &argv);
    MPI_Comm_size(MPI_COMM_WORLD, &totalnodes);
    MPI_Comm_rank(MPI_COMM_WORLD, &mynode);

 
    {
        int sum, startval, endval, accum;
        double start_time, end_time, exec_time;

      
        MPI_Barrier(MPI_COMM_WORLD);
        start_time = MPI_Wtime();

   
        sum = 0;
        startval = 1000 * mynode / totalnodes + 1;
        endval = 1000 * (mynode + 1) / totalnodes;
        for (int i = startval; i <= endval; i++) {
            sum = sum + i;
        }

        if (mynode != 0) {
  
            MPI_Send(&sum, 1, MPI_INT, 0, 1, MPI_COMM_WORLD);
        }
        else {
  
            for (int j = 1; j < totalnodes; j++) {
                MPI_Recv(&accum, 1, MPI_INT, j, 1, MPI_COMM_WORLD, &status);
                sum = sum + accum; 
            }
        }


        MPI_Barrier(MPI_COMM_WORLD);
        end_time = MPI_Wtime();
        exec_time = end_time - start_time;

      
        if (mynode == 0) {
            std::cout << "--- EXERCISE 1: RESULTS (" << totalnodes << " nodes) ---" << std::endl;
            std::cout << "Total sum from 1 to 1000: " << sum << std::endl;
            std::cout << std::fixed << std::setprecision(10); // For precise time output
            std::cout << "Execution time: " << exec_time << " seconds" << std::endl;
            std::cout << "------------------------------------------" << std::endl << std::endl;
        }
    }

  
  
    MPI_Barrier(MPI_COMM_WORLD);

    
    { 
        const int BUFFER_SIZE = 5; 
        int my_data[BUFFER_SIZE];

        
        for (int i = 0; i < BUFFER_SIZE; i++) {
            my_data[i] = mynode;
        }

        if (mynode == 0) {
           
            int total_received_elements = (totalnodes - 1) * BUFFER_SIZE;

           
            std::vector<int> all_data;
            if (totalnodes > 1) {
                all_data.resize(total_received_elements);
            }

            std::cout << "--- EXERCISE 2: RESULTS (Node 0) ---" << std::endl;
            std::cout << "Node 0: Waiting for " << (totalnodes - 1) << " buffers..." << std::endl;

          
            for (int j = 1; j < totalnodes; j++) {

             
                int* receive_offset = all_data.data() + (j - 1) * BUFFER_SIZE;

           
                MPI_Recv(receive_offset, 
                    BUFFER_SIZE,   
                    MPI_INT,        
                    j,             
                    2,              
                    MPI_COMM_WORLD,
                    &status);

                std::cout << "Node 0: Received buffer from node " << j << std::endl;
            }

            if (totalnodes > 1) {
                std::cout << "Node 0: All buffers collection complete." << std::endl;

               
                int elements_to_print = std::min(total_received_elements, 15);
                std::cout << "Node 0: Collected array contents (first " << elements_to_print << " elements): ";
                for (int i = 0; i < elements_to_print; ++i) {
                    std::cout << all_data[i] << " ";
                }
                std::cout << std::endl;
            }
            else {
                std::cout << "Node 0: Only one node running, no data to collect." << std::endl;
            }
            std::cout << "------------------------------------------" << std::endl;

        }
        else {
            

      
            MPI_Send(my_data,        
                BUFFER_SIZE,   
                MPI_INT,        
                0,             
                2,              
                MPI_COMM_WORLD);
        }
    } 


    MPI_Finalize();
    return 0;
}