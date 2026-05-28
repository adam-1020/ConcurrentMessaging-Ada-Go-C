with Ada.Text_IO; use Ada.Text_IO;
with Ada.Command_Line; use Ada.Command_Line;
with Ada.Numerics.Discrete_Random;

procedure main is
   package Rand_Pos is new Ada.Numerics.Discrete_Random (Positive);
   N : Positive := 5;
   M : Positive := 5;

begin
   if Argument_Count > 0 then
      N := Positive'Value (Argument (1));
   end if;
   if Argument_Count > 1 then
      M := Positive'Value (Argument (2));
   end if;

   declare
      -- Console is a protected object that serialises all output.
      protected Console is
         procedure Put_Line (S : in String);
      end Console;
      protected body Console is
         procedure Put_Line (S : in String) is
         begin
            Ada.Text_IO.Put_Line (S);
         end Put_Line;
      end Console;

      -- Barrier blocks callers on Wait_All until Signal has been called Threshold times.
      protected type Barrier (Threshold : Positive) is
         entry    Wait_All;
         procedure Signal;
      private
         Done : Natural := 0;
      end Barrier;
      protected body Barrier is
         entry Wait_All when Done >= Threshold is
         begin
            null;
         end Wait_All;
         procedure Signal is
         begin
            Done := Done + 1;
         end Signal;
      end Barrier;

      type Message is record
         From    : Positive;
         To_User : Positive;
         Content : Natural;
      end record;

      -- Counter is a thread-safe integer counter.
      protected type Counter is
         procedure Increment;
         function  Value return Natural;
      private
         Count : Natural := 0;
      end Counter;
      protected body Counter is
         procedure Increment is
         begin
            Count := Count + 1;
         end Increment;
         function Value return Natural is
         begin
            return Count;
         end Value;
      end Counter;

      type Counter_Array is array (1 .. N) of Counter;
      Received  : Counter_Array;
      Delivered : Counter;

      All_Sent     : Barrier (N);
      All_Received : Barrier (N);
      All_Ready    : Barrier (N);

      -- Receiver_Task handles incoming messages for one user.
      -- It accepts Receive calls from the server and exits on Finish.
      task type Receiver_Task is
         entry Init    (Id : in Positive);
         entry Receive (Msg : in Message);
         entry Finish;
      end Receiver_Task;

      type Receiver_Ptr is access Receiver_Task;
      Receivers : array (1 .. N) of Receiver_Ptr;

      task body Receiver_Task is
         My_Id : Positive;
      begin
         accept Init (Id : in Positive) do
            My_Id := Id;
         end Init;

         Console.Put_Line ("[U" & Positive'Image (My_Id) & " RCV] Ready.");

         loop
            select
               accept Receive (Msg : in Message) do
                  Console.Put_Line
                    ("[U" & Positive'Image (My_Id) &
                     " RCV] Received from U" & Positive'Image (Msg.From) &
                     "  (msg #"              & Natural'Image (Msg.Content) & ")");
                  Received (My_Id).Increment;
               end Receive;
            or
               accept Finish;
               exit;
            end select;
         end loop;

         Console.Put_Line ("[U" & Positive'Image (My_Id) & " RCV] Done.");
         All_Received.Signal;
      end Receiver_Task;

      task type User_Task is
         entry Init (Id : in Positive);
         entry Go;
      end User_Task;

      type User_Ptr is access User_Task;
      Users : array (1 .. N) of User_Ptr;

      task Server is
         entry Send (Msg : in Message);
      end Server;

      task body Server is
         Cur : Message;
      begin
         Console.Put_Line ("[SERVER] Started.");
         loop
            select
               accept Send (Msg : in Message) do
                  Cur := Msg;
                  Console.Put_Line
                    ("[SERVER] U" & Positive'Image (Cur.From) &
                     " -> U"      & Positive'Image (Cur.To_User) &
                     "  (msg #"   & Natural'Image (Cur.Content) &
                     ") | delivering...");
                  -- Rendezvous with the receiver task — blocks until receiver accepts.
                  Receivers (Cur.To_User).Receive (Cur);
                  Delivered.Increment;
                  Console.Put_Line
                    ("[SERVER] ACK U" & Positive'Image (Cur.From) &
                     " -> U"          & Positive'Image (Cur.To_User) &
                     " msg #"         & Natural'Image (Cur.Content) &
                     " | total:"      & Natural'Image (Delivered.Value));
               end Send;
            or
               terminate;
            end select;
         end loop;
      end Server;

      task body User_Task is
         My_Id  : Positive;
         Gen    : Rand_Pos.Generator;
         Target : Positive;
         Msg    : Message;
      begin
         accept Init (Id : in Positive) do
            My_Id := Id;
         end Init;

         -- Each User_Task creates and registers its own Receiver_Task.
         -- Equivalent to Go's: go func() { select receiverChs/finishChs }()
         Receivers (My_Id) := new Receiver_Task;
         Receivers (My_Id).Init (My_Id);

         All_Ready.Signal; -- "my receiver is ready"

         -- Wait until all receivers are initialised before starting to send.
         accept Go;

         Console.Put_Line ("[U" & Positive'Image (My_Id) & " SND] Started.");

         Rand_Pos.Reset (Gen, My_Id);
         for I in 1 .. M loop
            Target := (Rand_Pos.Random (Gen) mod N) + 1;
            Msg    := (From => My_Id, To_User => Target, Content => I);
            Console.Put_Line
              ("[U" & Positive'Image (My_Id) & " SND] Sending msg #" &
               Natural'Image (I) & " -> U" & Positive'Image (Target) &
               " | waiting for ACK...");
            Server.Send (Msg); -- blocks until server completes the rendezvous
            Console.Put_Line
              ("[U" & Positive'Image (My_Id) & " SND] ACK (msg #" &
               Natural'Image (I) & ").");
         end loop;

         Console.Put_Line
           ("[U" & Positive'Image (My_Id) & " SND] Done sending.");
         All_Sent.Signal;
      end User_Task;

   begin
      for I in 1 .. N loop
         Users (I) := new User_Task;
         Users (I).Init (I);
      end loop;

      -- Wait until every User_Task has created its Receiver_Task.
      All_Ready.Wait_All;

      -- All Receivers(I) are now initialised — unblock senders.
      for I in 1 .. N loop
         Users (I).Go;
      end loop;

      All_Sent.Wait_All;

      Console.Put_Line
        ("[MAIN] All users done sending. Shutting down receivers...");

      for I in 1 .. N loop
         Receivers (I).Finish;
      end loop;

      All_Received.Wait_All;

      New_Line;
      Console.Put_Line ("=== SUMMARY ===");
      Console.Put_Line ("Users             :" & Positive'Image (N));
      Console.Put_Line ("Messages per user :" & Positive'Image (M));
      Console.Put_Line ("Total sent        :" & Natural'Image (N * M));
      Console.Put_Line ("Total delivered   :" & Natural'Image (Delivered.Value));
      New_Line;
      for I in 1 .. N loop
         Console.Put_Line
           ("  U" & Positive'Image (I) &
            "  received:" & Natural'Image (Received (I).Value));
      end loop;
   end;

end main;
